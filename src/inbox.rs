//! Consumer Inbox deduplication and exception (recovery/repair) persistence.
//!
//! Inbox rows are keyed by the logical consumer and event ID and store the envelope plus its
//! content hash, so a redelivered identical event is skipped while the same ID with different
//! content is reported as a conflict instead of overwriting the processed identity. Exception rows
//! are keyed by consumer, stream, topic, partition, source offset, and reason so a corrupt payload
//! without a parseable ID can still be located and is never written over a normal dedup row.

use crate::protocol::EventEnvelope;
use sea_orm::entity::prelude::*;
use sea_orm::{
    ActiveValue::NotSet, ActiveValue::Set, ConnectionTrait, EntityTrait, TryInsertResult,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

mod inbox_entity {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "inbox_event")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub consumer: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub event_id: Uuid,
        pub envelope: Vec<u8>,
        pub content_hash: Vec<u8>,
        pub status: String,
        pub stream: String,
        pub topic: String,
        pub partition_id: i32,
        pub source_offset: i64,
        pub detail: Option<String>,
        pub observation_version: i64,
        pub reported_observation_version: i64,
        pub created_at: DateTimeWithTimeZone,
        pub updated_at: DateTimeWithTimeZone,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

mod inbox_exception_entity {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "inbox_exception")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub exception_id: i64,
        pub consumer: String,
        pub event_id: Option<Uuid>,
        pub envelope: Vec<u8>,
        pub content_hash: Vec<u8>,
        pub stream: String,
        pub topic: String,
        pub partition_id: i32,
        pub source_offset: i64,
        pub reason: String,
        pub status: String,
        pub created_at: DateTimeWithTimeZone,
        pub resolved_at: Option<DateTimeWithTimeZone>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

/// Source position of one delivered record, denormalized onto the inbox row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryContext {
    pub stream: String,
    pub topic: String,
    pub partition_id: u32,
    pub source_offset: u64,
}

/// How the inbox decided to treat a delivered event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DedupDecision {
    /// Not seen before; the handler must run.
    New,
    /// Already processed with identical content; skip the handler and commit the offset.
    Duplicate,
    /// The same ID was processed with different content; isolate instead of overwriting.
    Conflict,
}

/// Why a delivery was isolated from the normal processing path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuarantineReason {
    /// The payload could not be parsed or has no usable event ID.
    CorruptEnvelope,
    /// The source, event type, route, or version is not authorized for this consumer.
    Unauthorized,
    /// The same event ID was already processed with different content.
    Conflict,
    /// The handler permanently rejected the event.
    Permanent,
    /// Temporary failures exhausted the configured retry budget.
    RetryExhausted,
}

impl QuarantineReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            QuarantineReason::CorruptEnvelope => "corrupt_envelope",
            QuarantineReason::Unauthorized => "unauthorized",
            QuarantineReason::Conflict => "conflict",
            QuarantineReason::Permanent => "permanent",
            QuarantineReason::RetryExhausted => "retry_exhausted",
        }
    }
}

/// An inbox exception entry keyed by the consumer and source position.
#[derive(Debug, Clone)]
pub struct InboxExceptionRecord {
    pub consumer: String,
    pub event_id: Option<Uuid>,
    pub envelope: Vec<u8>,
    pub stream: String,
    pub topic: String,
    pub partition_id: u32,
    pub source_offset: u64,
    pub reason: QuarantineReason,
    pub detail: Option<String>,
}

/// Consumer-facing dedup and exception persistence, bound to one logical consumer group.
#[derive(Debug, Clone)]
pub struct Inbox {
    group: String,
}

impl Inbox {
    #[must_use]
    pub fn new(group: impl Into<String>) -> Self {
        Self {
            group: group.into(),
        }
    }

    #[must_use]
    pub fn group(&self) -> &str {
        &self.group
    }

    /// Registers the event for this consumer and reports how the consumer should proceed.
    ///
    /// The insert uses `ON CONFLICT DO NOTHING` and reports `Inserted` only when this call created
    /// the row, so two replicas racing on the same redelivered event agree on a single handler
    /// run. A conflict re-reads the committed row to distinguish an identical redelivery from a
    /// same-ID/different-content conflict.
    pub async fn register<C>(
        &self,
        connection: &C,
        delivery: &DeliveryContext,
        event: &EventEnvelope,
    ) -> Result<DedupDecision, InboxError>
    where
        C: ConnectionTrait,
    {
        let content_hash = event.fingerprint().to_vec();
        let model = inbox_entity::ActiveModel {
            consumer: Set(self.group.clone()),
            event_id: Set(event.event_id()),
            envelope: Set(event.original_bytes().to_vec()),
            content_hash: Set(content_hash.clone()),
            status: Set("processed".to_owned()),
            stream: Set(delivery.stream.clone()),
            topic: Set(delivery.topic.clone()),
            partition_id: Set(delivery.partition_id as i32),
            source_offset: Set(delivery.source_offset as i64),
            detail: NotSet,
            observation_version: NotSet,
            reported_observation_version: NotSet,
            created_at: NotSet,
            updated_at: NotSet,
        };
        let result = inbox_entity::Entity::insert(model)
            .on_conflict_do_nothing()
            .exec(connection)
            .await
            .map_err(|_| InboxError::Database)?;
        match result {
            TryInsertResult::Inserted(_) => Ok(DedupDecision::New),
            TryInsertResult::Conflicted | TryInsertResult::Empty => {
                let stored =
                    inbox_entity::Entity::find_by_id((self.group.clone(), event.event_id()))
                        .one(connection)
                        .await
                        .map_err(|_| InboxError::Database)?
                        .ok_or(InboxError::Database)?;
                Ok(classify(&stored.content_hash, &content_hash))
            }
        }
    }

    /// Persists an inbox exception idempotently by source position and reason.
    pub async fn quarantine<C>(
        &self,
        connection: &C,
        record: &InboxExceptionRecord,
    ) -> Result<(), InboxError>
    where
        C: ConnectionTrait,
    {
        let model = inbox_exception_entity::ActiveModel {
            exception_id: NotSet,
            consumer: Set(record.consumer.clone()),
            event_id: Set(record.event_id),
            envelope: Set(record.envelope.clone()),
            content_hash: Set(content_hash(&record.envelope)),
            stream: Set(record.stream.clone()),
            topic: Set(record.topic.clone()),
            partition_id: Set(record.partition_id as i32),
            source_offset: Set(record.source_offset as i64),
            reason: Set(record.reason.as_str().to_owned()),
            status: NotSet,
            created_at: NotSet,
            resolved_at: NotSet,
        };
        // The generated exception_id is never reused on replay. Deduplicate on
        // the unique broker position and reason, without requesting a new ID.
        use inbox_exception_entity::Column as C;
        inbox_exception_entity::Entity::insert(model)
            .on_conflict(
                sea_orm::sea_query::OnConflict::columns([
                    C::Consumer,
                    C::Stream,
                    C::Topic,
                    C::PartitionId,
                    C::SourceOffset,
                    C::Reason,
                ])
                .do_nothing()
                .to_owned(),
            )
            .exec_without_returning(connection)
            .await
            .map_err(|_| InboxError::Database)?;
        Ok(())
    }
}

/// Consumer persistence failures. Driver text and connection details are intentionally hidden.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InboxError {
    #[error("consumer inbox operation failed")]
    Database,
}

fn content_hash(bytes: &[u8]) -> Vec<u8> {
    Sha256::digest(bytes).to_vec()
}

fn classify(stored_content_hash: &[u8], content_hash: &[u8]) -> DedupDecision {
    if stored_content_hash == content_hash {
        DedupDecision::Duplicate
    } else {
        DedupDecision::Conflict
    }
}
