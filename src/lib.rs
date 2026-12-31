//! PostgreSQL transactional outbox and Iggy consumer SDK.
//!
//! The SDK is a library, not a deployable service: there is no executable, configuration loader,
//! or runtime configuration file. Hosts inject the transaction, handler, broker source, and
//! settings explicitly.

#[cfg(feature = "postgres")]
pub mod consumer;
#[cfg(feature = "iggy")]
pub mod iggy;
#[cfg(feature = "postgres")]
pub mod inbox;
#[cfg(feature = "postgres")]
pub mod postgres;
pub mod protocol;
mod provenance;
pub mod routing;
pub mod source;
