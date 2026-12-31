//! PostgreSQL outbox persistence inside a caller-owned transaction.
//!
//! The producer only inserts immutable envelope rows and their denormalized identity/routing
//! columns plus any host-provided source. It never begins, commits, or rolls back the host transaction and never performs
//! remote I/O. Relay-managed columns (status, retry, lease, observation, timestamps) are left to
//! their database defaults. The host owns the transaction lifecycle and commits or rolls back
//! exactly once.

pub use crate::provenance::Source;

use crate::protocol::EventEnvelope;
use crate::routing::{Authorization, RoutingError, StaticTopology};
use sea_orm::entity::prelude::*;
use sea_orm::{
    ActiveValue::NotSet, ActiveValue::Set, ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter,
};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

/// The `outbox_event` table. Column names are part of the cross-language SQL contract.
mod entity {
    use super::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "outbox_event")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub event_id: Uuid,
        pub traceparent: Option<String>,
        pub tracestate: Option<String>,
        pub envelope: Vec<u8>,
        pub content_hash: Vec<u8>,
        pub event_type: String,
        pub source: String,
        pub subject_id: String,
        pub correlation_id: String,
        pub route: Option<String>,
        pub event_version: i32,
        pub occurred_at: DateTimeWithTimeZone,
        pub stream: String,
        pub topic: String,
        pub status: String,
        pub retry_count: i32,
        pub version: i64,
        pub lease_owner: Option<String>,
        pub lease_until: Option<DateTimeWithTimeZone>,
        pub next_attempt_at: DateTimeWithTimeZone,
        pub last_error: Option<String>,
        pub published_at: Option<DateTimeWithTimeZone>,
        pub observation_version: i64,
        pub reported_observation_version: i64,
        pub created_at: DateTimeWithTimeZone,
        pub updated_at: DateTimeWithTimeZone,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

/// Writes immutable envelopes without owning, committing, or rolling back the host transaction.
#[derive(Debug, Clone)]
pub struct OutboxWriter {
    topology: StaticTopology,
    sources: BTreeMap<Uuid, Source>,
}

impl OutboxWriter {
    #[must_use]
    pub const fn new(topology: StaticTopology) -> Self {
        Self {
            topology,
            sources: BTreeMap::new(),
        }
    }

    /// Bind sources for this transaction only, keyed independently of event bytes.
    #[must_use]
    pub fn with_sources(
        mut self,
        sources: impl IntoIterator<Item = (Uuid, Option<Source>)>,
    ) -> Self {
        self.sources = sources
            .into_iter()
            .filter_map(|(id, s)| s.map(|source| (id, source)))
            .collect();
        self
    }

    /// Writes one event through the same path as a batch.
    pub async fn write<C>(&self, connection: &C, event: &EventEnvelope) -> Result<(), PostgresError>
    where
        C: ConnectionTrait,
    {
        self.write_batch(connection, std::slice::from_ref(event))
            .await
    }

    /// Inserts a batch and reuses content-identical existing IDs.
    ///
    /// The batch is classified before any insert: an event whose ID already exists with different
    /// content fails the whole batch before a row is written, so a rejected batch leaves no partial
    /// rows inside the host transaction. A concurrent same-ID/different-content write is re-checked
    /// after the insert; the host is expected to roll back on the returned error.
    pub async fn write_batch<C>(
        &self,
        connection: &C,
        events: &[EventEnvelope],
    ) -> Result<(), PostgresError>
    where
        C: ConnectionTrait,
    {
        // Deduplicate within the batch and authorize every event before touching the database.
        let mut unique: BTreeMap<Uuid, &EventEnvelope> = BTreeMap::new();
        for event in events {
            if let Some(previous) = unique.insert(event.event_id(), event)
                && previous.original_bytes() != event.original_bytes()
            {
                return Err(PostgresError::Conflict(event.event_id()));
            }
            let _ = self.topology.authorize(event)?;
        }
        if unique.is_empty() {
            return Ok(());
        }

        let ids: Vec<Uuid> = unique.keys().copied().collect();

        // Read existing rows once, set-based, to classify without partial writes.
        let existing = entity::Entity::find()
            .filter(entity::Column::EventId.is_in(ids.clone()))
            .all(connection)
            .await
            .map_err(|_| PostgresError::Database("read outbox batch"))?;

        let stored: BTreeMap<Uuid, Vec<u8>> = existing
            .into_iter()
            .map(|row| (row.event_id, row.content_hash))
            .collect();

        let mut inserts = Vec::new();
        for (id, event) in &unique {
            let hash = event.fingerprint();
            match stored.get(id) {
                Some(stored_hash) if stored_hash.as_slice() == hash.as_slice() => {}
                Some(_) => return Err(PostgresError::Conflict(*id)),
                None => {
                    let authorization = self.topology.authorize(event)?;
                    inserts.push(active_model(event, &authorization, self.sources.get(id)));
                }
            }
        }

        if !inserts.is_empty() {
            entity::Entity::insert_many(inserts)
                .on_conflict_do_nothing()
                .exec(connection)
                .await
                .map_err(|_| PostgresError::Database("insert outbox batch"))?;
        }

        // Re-check the content hash to surface a concurrent same-ID/different-content write.
        let rows = entity::Entity::find()
            .filter(entity::Column::EventId.is_in(ids))
            .all(connection)
            .await
            .map_err(|_| PostgresError::Database("verify outbox batch"))?;
        for row in rows {
            if let Some(event) = unique.get(&row.event_id)
                && row.content_hash.as_slice() != event.fingerprint().as_slice()
            {
                return Err(PostgresError::Conflict(row.event_id));
            }
        }
        Ok(())
    }
}

fn active_model(
    event: &EventEnvelope,
    authorization: &Authorization,
    source: Option<&Source>,
) -> entity::ActiveModel {
    entity::ActiveModel {
        traceparent: Set(source.map(|s| s.parent.clone())),
        tracestate: Set(source.and_then(|s| s.state.clone())),
        event_id: Set(event.event_id()),
        envelope: Set(event.original_bytes().to_vec()),
        content_hash: Set(event.fingerprint().to_vec()),
        event_type: Set(event.event_type().to_owned()),
        source: Set(event.source().to_owned()),
        subject_id: Set(event.subject_id().to_owned()),
        correlation_id: Set(event.correlation_id().to_owned()),
        route: Set(event.route().map(str::to_owned)),
        event_version: Set(event.event_version() as i32),
        occurred_at: Set(event.occurred_at().fixed_offset()),
        stream: Set(authorization.destination.stream.clone()),
        topic: Set(authorization.destination.topic.clone()),
        status: NotSet,
        retry_count: NotSet,
        version: NotSet,
        lease_owner: NotSet,
        lease_until: NotSet,
        next_attempt_at: NotSet,
        last_error: NotSet,
        published_at: NotSet,
        observation_version: NotSet,
        reported_observation_version: NotSet,
        created_at: NotSet,
        updated_at: NotSet,
    }
}

/// Public producer failures. Driver text and connection details are intentionally hidden.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PostgresError {
    #[error(transparent)]
    Routing(#[from] RoutingError),
    #[error("event ID already exists with different content: {0}")]
    Conflict(Uuid),
    #[error("PostgreSQL operation failed: {0}")]
    Database(&'static str),
}

/// Names used by the SQL contract, kept explicit for host migrations and alignment checks.
pub const REQUIRED_TABLES: [&str; 3] = ["outbox_event", "inbox_event", "inbox_exception"];

/// Returns sorted event IDs for diagnostics without exposing payload contents.
#[must_use]
pub fn event_ids(events: &[EventEnvelope]) -> BTreeSet<Uuid> {
    events.iter().map(EventEnvelope::event_id).collect()
}
