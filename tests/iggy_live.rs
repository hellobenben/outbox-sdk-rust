#![cfg(feature = "iggy")]

//! Live Iggy integration test for the Rust SDK's `IggySource` adapter.
//!
//! Ignored by default. It connects to a real Iggy broker (`OUTBOX_TEST_IGGY_URL`, or the local
//! `iggy://iggy:iggy@127.0.0.1:8290` broker when unset), uses a uniquely named stream, and deletes
//! that stream afterward so shared data is untouched.
//!
//! Run with `cargo test --features iggy --test iggy_live -- --ignored`.

use iggy::prelude::*;
use outbox_sdk::iggy::{IggySource, IggySourceConfig};
use outbox_sdk::source::{Record, Source};
use std::str::FromStr;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires a reachable Iggy broker (OUTBOX_TEST_IGGY_URL or local iggy://iggy:iggy@127.0.0.1:8290)"]
async fn iggy_source_commits_and_resumes_from_durable_offset() {
    let connection = std::env::var("OUTBOX_TEST_IGGY_URL")
        .unwrap_or_else(|_| "iggy://iggy:iggy@127.0.0.1:8290".to_owned());
    let stream = format!("outbox-verify-{}", Uuid::now_v7().simple());
    let topic = "events";
    let group = "verify-group";

    let client = IggyClient::from_connection_string(&connection).expect("parse connection string");
    client.connect().await.expect("connect to Iggy");

    let outcome = run_scenario(&client, &connection, &stream, topic, group).await;

    let _ = client
        .delete_stream(&Identifier::named(&stream).expect("stream identifier"))
        .await;
    outcome.expect("live Iggy scenario");
}

async fn run_scenario(
    client: &IggyClient,
    connection: &str,
    stream: &str,
    topic: &str,
    group: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    // Producer init creates the stream and topic (one partition) when absent.
    let producer = client.producer(stream, topic)?.build();
    producer.init().await?;

    let config = || IggySourceConfig {
        connection: connection.to_owned(),
        stream: stream.to_owned(),
        topic: topic.to_owned(),
        group: group.to_owned(),
        poll_wait: Duration::from_millis(500),
        connect_timeout: Duration::from_secs(5),
    };

    // Join the group before producing so its initial offset is zero regardless of whether a
    // server starts new groups from the first or the latest message.
    let mut first = IggySource::connect(config()).await?;

    let parent = "00-11111111111111111111111111111111-aaaaaaaaaaaaaaaa-01";
    let first_message = IggyMessage::builder()
        .payload(Vec::from(b"first").into())
        .user_headers(std::collections::BTreeMap::from([
            (
                HeaderKey::try_from("traceparent")?,
                HeaderValue::try_from(parent)?,
            ),
            (
                HeaderKey::try_from("tracestate")?,
                HeaderValue::try_from("x=ok")?,
            ),
        ]))
        .build()?;
    producer.send(vec![first_message]).await?;

    let record = poll_one(&mut first).await?;
    assert_eq!(record.payload.as_ref(), b"first");
    assert_eq!(
        record.provenance.as_ref().map(|s| s.fields()),
        Some((parent, Some("x=ok")))
    );
    first.commit(record.position).await?;
    first.shutdown().await?;
    drop(first);

    producer
        .send(vec![IggyMessage::from_str("second")?])
        .await?;

    // A fresh member of the same group must resume after the committed offset instead of
    // redelivering the first message.
    let mut second = IggySource::connect(config()).await?;
    let record = poll_one(&mut second).await?;
    assert_eq!(
        record.payload.as_ref(),
        b"second",
        "committed offset must be durable across consumer re-connection"
    );
    assert!(record.provenance.is_none());
    second.commit(record.position).await?;
    second.shutdown().await?;
    drop(second);

    Ok(())
}

async fn poll_one(source: &mut IggySource) -> Result<Record<Checkpoint>, String> {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match source.poll().await {
                Ok(Some(record)) => return Ok(record),
                Ok(None) => {}
                Err(error) => return Err(error.to_string()),
            }
        }
    })
    .await
    .map_err(|_| "timed out waiting for an Iggy record".to_owned())?
}
