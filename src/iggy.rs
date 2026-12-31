//! Iggy `Source` adapter for the consumer loop.
//!
//! The host still owns the connection string and calls `connect`/`shutdown`; this adapter only
//! polls, commits, and rewinds an already-built consumer, so durable offset persistence is the
//! broker's `commit` operation rather than a local buffer.

use crate::source::Provenance;
use crate::source::{Record, Source, SourceError};
use async_trait::async_trait;
use futures_util::StreamExt;
use iggy::prelude::{
    Checkpoint, Client, ClientWrapper, CommitPolicy, IggyClient, IggyConsumer, PollOptions,
    PollingStrategy, TcpClient,
};
use iggy_binary_protocol::WireUserHeaders;
use std::time::Duration;

fn from_entries<'a>(
    entries: impl IntoIterator<Item = (u8, &'a [u8], u8, &'a [u8])>,
) -> Option<Provenance> {
    const STRING: u8 = 2;
    let (mut parent, mut state) = (None, None);
    for (kt, key, vt, value) in entries {
        let slot = if key.eq_ignore_ascii_case(b"traceparent") {
            &mut parent
        } else if key.eq_ignore_ascii_case(b"tracestate") {
            &mut state
        } else {
            continue;
        };
        if kt != STRING || vt != STRING || !(1..=255).contains(&value.len()) || slot.is_some() {
            return None;
        }
        *slot = Some(std::str::from_utf8(value).ok()?);
    }
    Provenance::new(parent?, state)
}

#[test]
fn ambiguous_headers_are_ignored() {
    let p = "00-11111111111111111111111111111111-aaaaaaaaaaaaaaaa-01";
    let header = (2, b"traceparent".as_slice(), 2, p.as_bytes());
    assert!(from_entries([header]).is_some());
    assert!(from_entries([header, header]).is_none());
    assert!(from_entries([header, (2, b"TraceParent", 2, p.as_bytes())]).is_none());
    assert!(from_entries([header, (2, b"tracestate", 1, b"x=1")]).is_none());
    assert!(from_entries([header, (2, b"tracestate", 2, b"x=1,x=2")]).is_none());
}

/// Host-injected Iggy connection settings. No defaults are applied implicitly.
#[derive(Debug, Clone)]
pub struct IggySourceConfig {
    pub connection: String,
    pub stream: String,
    pub topic: String,
    pub group: String,
    pub poll_wait: Duration,
    pub connect_timeout: Duration,
}

/// A manual-commit consumer handle for one stream and topic.
pub struct IggySource {
    consumer: IggyConsumer,
    stream: String,
    topic: String,
    poll_wait: Duration,
    pending: Option<Checkpoint>,
}

impl IggySource {
    /// Connects, joins the consumer group, and initializes the manual-commit consumer.
    pub async fn connect(config: IggySourceConfig) -> Result<Self, SourceError> {
        let tcp =
            TcpClient::from_connection_string(&config.connection).map_err(|_| SourceError::Read)?;
        let client = IggyClient::new(ClientWrapper::Tcp(tcp));
        tokio::time::timeout(config.connect_timeout, client.connect())
            .await
            .map_err(|_| SourceError::Read)?
            .map_err(|_| SourceError::Read)?;
        let mut consumer = client
            .consumer_group(&config.group, &config.stream, &config.topic)
            .map_err(|_| SourceError::Read)?
            .polling_strategy(PollingStrategy::next())
            .poll_options(PollOptions {
                commit: CommitPolicy::Manual,
                ..PollOptions::wait(config.poll_wait.into())
            })
            .build();
        consumer.init().await.map_err(|_| SourceError::Read)?;
        Ok(Self {
            consumer,
            stream: config.stream,
            topic: config.topic,
            poll_wait: config.poll_wait,
            pending: None,
        })
    }

    /// Leaves the consumer group and flushes stored offsets so another member can take over the
    /// assignment without waiting for session expiry. Call this before dropping the source.
    pub async fn shutdown(&mut self) -> Result<(), SourceError> {
        self.consumer
            .shutdown()
            .await
            .map_err(|_| SourceError::Close)
    }
}

#[async_trait]
impl Source for IggySource {
    type Position = Checkpoint;

    fn stream(&self) -> &str {
        &self.stream
    }

    fn topic(&self) -> &str {
        &self.topic
    }

    async fn poll(&mut self) -> Result<Option<Record<Checkpoint>>, SourceError> {
        let message = match tokio::time::timeout(self.poll_wait, self.consumer.next()).await {
            Err(_) => return Ok(None),
            Ok(Some(Ok(message))) => message,
            Ok(Some(Err(_))) => return Err(SourceError::Read),
            Ok(None) => return Err(SourceError::Read),
        };
        let checkpoint = message.checkpoint();
        self.pending = Some(checkpoint);
        Ok(Some(Record {
            partition_id: checkpoint.partition_id(),
            offset: checkpoint.offset(),
            payload: message.message.payload.to_vec().into_boxed_slice(),
            position: checkpoint,
            provenance: message
                .message
                .user_headers
                .and_then(|raw| WireUserHeaders::from_bytes(raw).ok())
                .and_then(|headers| {
                    from_entries(
                        headers
                            .iter()
                            .map(|e| (e.key_kind.0, e.key, e.value_kind.0, e.value)),
                    )
                }),
        }))
    }

    async fn commit(&mut self, position: Checkpoint) -> Result<(), SourceError> {
        if self.pending == Some(position) {
            self.pending = None;
        }
        self.consumer
            .commit(position)
            .await
            .map_err(|_| SourceError::Commit)
    }

    async fn rewind(&mut self) -> Result<(), SourceError> {
        // Rewind the partition that delivered the failed message so its uncommitted records are
        // redelivered instead of being skipped past the failure.
        if let Some(checkpoint) = self.pending.take() {
            self.consumer
                .seek(checkpoint.partition_id(), PollingStrategy::next())
                .await
                .map_err(|_| SourceError::Rewind)?;
        }
        Ok(())
    }
}
