//! Broker source port: polling, committing, and rewinding records with their durable positions.
//! Kept independent of the `postgres` feature so broker adapters such as the Iggy source can be
//! compiled and tested without the PostgreSQL inbox/outbox modules.

pub use crate::provenance::Source as Provenance;
use async_trait::async_trait;

/// A single record delivered by a broker partition, with its durable position.
#[derive(Debug, Clone)]
pub struct Record<P> {
    pub partition_id: u32,
    pub offset: u64,
    pub payload: Box<[u8]>,
    pub position: P,
    pub provenance: Option<Provenance>,
}

/// Broker operations for one assigned partition. The host owns connect, join, and disconnect;
/// the SDK only polls, commits, and rewinds through this handle.
#[async_trait]
pub trait Source: Send {
    type Position: Clone + Send + Sync + 'static;

    /// Stream and topic this source is subscribed to, used to locate quarantined deliveries.
    fn stream(&self) -> &str;
    fn topic(&self) -> &str;

    async fn poll(&mut self) -> Result<Option<Record<Self::Position>>, SourceError>;

    /// Persistibly commits the position after the surrounding host transaction committed.
    async fn commit(&mut self, position: Self::Position) -> Result<(), SourceError>;

    /// Rewinds the partition so the next poll redelivers the uncommitted records, clearing any
    /// records the broker may have already prefetched past a failed message.
    async fn rewind(&mut self) -> Result<(), SourceError>;
}

/// Broker operation failures.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SourceError {
    #[error("broker read failed")]
    Read,
    #[error("broker offset commit failed")]
    Commit,
    #[error("broker rewind failed")]
    Rewind,
    #[error("broker shutdown failed")]
    Close,
}
