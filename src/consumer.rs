//! Consumer loop: authorized dispatch, transactional Inbox dedup, handler plus derived events
//! in one host transaction, and original-position offset commit only after that transaction
//! commits. The host owns broker connect/join/disconnect and injects a transaction factory plus
//! the handler; the SDK never commits a transaction the host is using for its own business work.

use crate::inbox::{
    DedupDecision, DeliveryContext, Inbox, InboxError, InboxExceptionRecord, QuarantineReason,
};
use crate::postgres::{OutboxWriter, PostgresError};
use crate::protocol::EventEnvelope;
use crate::routing::StaticTopology;
use async_trait::async_trait;
use sea_orm::DatabaseTransaction;
use std::time::Duration;

pub use crate::source::{Record, Source, SourceError};

/// Host-injected transaction factory. The SDK begins and ends only its own transactions.
#[async_trait]
pub trait TransactionProvider: Send + Sync {
    async fn begin(&self) -> Result<DatabaseTransaction, ConsumerError>;
}

/// Host-injected handler. It writes business tables through the provided transaction and returns
/// derived events, which the SDK persists as outbox events in the same transaction.
#[async_trait]
pub trait Handler: Send + Sync {
    async fn handle(
        &self,
        transaction: &DatabaseTransaction,
        event: &EventEnvelope,
    ) -> Result<Vec<EventEnvelope>, HandlerError>;
}

/// Retry and isolation policy for one consumer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Attempts before a temporary failure is parked in quarantine.
    pub max_attempts: u32,
    /// Base delay between retries and between empty polls.
    pub backoff: Duration,
    /// When true, a quarantined delivery commits its offset and processing continues; when false,
    /// the partition blocks at the failure (strong order).
    pub quarantine_continue: bool,
}

/// Handler failures, distinguishing retryable from permanent rejection.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HandlerError {
    #[error("temporary handler failure: {0}")]
    Retryable(String),
    #[error("permanent handler rejection: {0}")]
    Permanent(String),
}

/// Fatal consumer failures that stop the loop.
#[derive(Debug, thiserror::Error)]
pub enum ConsumerError {
    #[error(transparent)]
    Source(#[from] SourceError),
    #[error(transparent)]
    Inbox(#[from] InboxError),
    #[error("transaction begin failed")]
    Begin,
    #[error("transaction commit or rollback failed")]
    End,
}

/// The transactional result of one delivery, before the offset is committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessOutcome {
    /// The handler ran and derived events were persisted.
    Handled,
    /// Already processed with identical content; commit the offset without re-running.
    Duplicate,
    /// The same ID was processed with different content; quarantine instead of overwriting.
    Conflict,
}

pub type DeliveryFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), ConsumerError>> + Send + 'a>>;

/// Hosts instrument this future per delivery, including retries and the original commit.
/// Scope must poll the supplied future to completion and propagate its result.
pub trait DeliveryScope: Send + Sync {
    fn wrap<'a>(
        &'a self,
        metadata: Option<&crate::source::Provenance>,
        work: DeliveryFuture<'a>,
    ) -> DeliveryFuture<'a>;
    /// Inject the active handler context for derived events, never the incoming parent.
    fn current(&self) -> Option<crate::source::Provenance> {
        None
    }
}

/// A consumer bound to one logical group and a static topology.
pub struct Consumer {
    scope: Option<Box<dyn DeliveryScope>>,
    topology: StaticTopology,
    inbox: Inbox,
    writer: OutboxWriter,
    policy: RetryPolicy,
}

impl Consumer {
    #[must_use]
    pub fn with_scope(mut self, scope: impl DeliveryScope + 'static) -> Self {
        self.scope = Some(Box::new(scope));
        self
    }
    #[must_use]
    pub fn new(group: impl Into<String>, topology: StaticTopology, policy: RetryPolicy) -> Self {
        Self {
            scope: None,
            topology: topology.clone(),
            inbox: Inbox::new(group),
            writer: OutboxWriter::new(topology),
            policy,
        }
    }

    /// Runs the partition loop until the source ends or a fatal error occurs. Dropping the
    /// returned future cancels the loop safely: a transaction is only committed on success and an
    /// offset is only committed after its transaction commits, so a redelivered event is deduplicated.
    pub async fn run<S, H, P>(
        &self,
        source: &mut S,
        handler: &H,
        provider: &P,
    ) -> Result<(), ConsumerError>
    where
        S: Source,
        H: Handler,
        P: TransactionProvider,
    {
        loop {
            let Some(record) = source.poll().await? else {
                tokio::time::sleep(self.policy.backoff).await;
                continue;
            };

            let work = self.deliver(source, handler, provider, &record);
            if let Some(scope) = &self.scope {
                scope
                    .wrap(record.provenance.as_ref(), Box::pin(work))
                    .await?;
            } else {
                work.await?;
            }
        }
    }

    async fn deliver<S: Source, H: Handler, P: TransactionProvider>(
        &self,
        source: &mut S,
        handler: &H,
        provider: &P,
        record: &Record<S::Position>,
    ) -> Result<(), ConsumerError> {
        let delivery = DeliveryContext {
            stream: source.stream().to_owned(),
            topic: source.topic().to_owned(),
            partition_id: record.partition_id,
            source_offset: record.offset,
        };

        let event = match EventEnvelope::from_bytes(&record.payload) {
            Ok(event) => event,
            Err(_) => {
                self.quarantine(
                    source,
                    provider,
                    record,
                    None,
                    QuarantineReason::CorruptEnvelope,
                    None,
                )
                .await?;
                return Ok(());
            }
        };

        if self.topology.authorize(&event).is_err() {
            self.quarantine(
                source,
                provider,
                record,
                Some(&event),
                QuarantineReason::Unauthorized,
                None,
            )
            .await?;
            return Ok(());
        }

        let mut attempts = 0u32;
        loop {
            let transaction = provider.begin().await?;
            match self.process(&transaction, &delivery, &event, handler).await {
                Ok(ProcessOutcome::Handled | ProcessOutcome::Duplicate) => {
                    transaction.commit().await.map_err(|_| ConsumerError::End)?;
                    source.commit(record.position.clone()).await?;
                    break;
                }
                Ok(ProcessOutcome::Conflict) => {
                    transaction
                        .rollback()
                        .await
                        .map_err(|_| ConsumerError::End)?;
                    self.quarantine(
                        source,
                        provider,
                        record,
                        Some(&event),
                        QuarantineReason::Conflict,
                        None,
                    )
                    .await?;
                    break;
                }
                Err(HandlerError::Permanent(detail)) => {
                    transaction
                        .rollback()
                        .await
                        .map_err(|_| ConsumerError::End)?;
                    self.quarantine(
                        source,
                        provider,
                        record,
                        Some(&event),
                        QuarantineReason::Permanent,
                        Some(detail),
                    )
                    .await?;
                    break;
                }
                Err(HandlerError::Retryable(_)) => {
                    transaction
                        .rollback()
                        .await
                        .map_err(|_| ConsumerError::End)?;
                    attempts += 1;
                    if attempts > self.policy.max_attempts {
                        self.quarantine(
                            source,
                            provider,
                            record,
                            Some(&event),
                            QuarantineReason::RetryExhausted,
                            None,
                        )
                        .await?;
                        break;
                    }
                    source.rewind().await?;
                    tokio::time::sleep(self.policy.backoff).await;
                }
            }
        }
        Ok(())
    }
    /// The transactional core: inbox dedup, handler, and derived events, all in one transaction.
    /// This is separate from `run` so hosts can drive the transaction themselves and so the core
    /// can be unit-tested directly.
    pub async fn process<H: Handler>(
        &self,
        transaction: &DatabaseTransaction,
        delivery: &DeliveryContext,
        event: &EventEnvelope,
        handler: &H,
    ) -> Result<ProcessOutcome, HandlerError> {
        let decision = self
            .inbox
            .register(transaction, delivery, event)
            .await
            .map_err(|_| HandlerError::Retryable("inbox registration failed".to_owned()))?;
        match decision {
            DedupDecision::Duplicate => Ok(ProcessOutcome::Duplicate),
            DedupDecision::Conflict => Ok(ProcessOutcome::Conflict),
            DedupDecision::New => {
                let derived = handler.handle(transaction, event).await?;
                let scoped;
                let writer = if let Some(current) = self.scope.as_ref().and_then(|s| s.current()) {
                    scoped = self.writer.clone().with_sources(
                        derived
                            .iter()
                            .map(|e| (e.event_id(), Some(current.clone()))),
                    );
                    &scoped
                } else {
                    &self.writer
                };
                writer
                    .write_batch(transaction, &derived)
                    .await
                    .map_err(|error| match error {
                        PostgresError::Conflict(id) => {
                            HandlerError::Permanent(format!("derived event {id} conflicts"))
                        }
                        _ => HandlerError::Retryable("derived event persistence failed".to_owned()),
                    })?;
                Ok(ProcessOutcome::Handled)
            }
        }
    }

    async fn quarantine<S, P>(
        &self,
        source: &mut S,
        provider: &P,
        record: &Record<S::Position>,
        event: Option<&EventEnvelope>,
        reason: QuarantineReason,
        detail: Option<String>,
    ) -> Result<(), ConsumerError>
    where
        S: Source,
        P: TransactionProvider,
    {
        let entry = InboxExceptionRecord {
            consumer: self.inbox.group().to_owned(),
            event_id: event.map(EventEnvelope::event_id),
            envelope: event.map_or_else(
                || record.payload.to_vec(),
                |event| event.original_bytes().to_vec(),
            ),
            stream: source.stream().to_owned(),
            topic: source.topic().to_owned(),
            partition_id: record.partition_id,
            source_offset: record.offset,
            reason,
            detail,
        };
        let transaction = provider.begin().await?;
        self.inbox.quarantine(&transaction, &entry).await?;
        transaction.commit().await.map_err(|_| ConsumerError::End)?;
        if self.policy.quarantine_continue {
            source.commit(record.position.clone()).await?;
        }
        Ok(())
    }
}
