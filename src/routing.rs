//! Exact static source, event-type, route, and version authorization.

use crate::protocol::EventEnvelope;
use std::collections::{BTreeMap, BTreeSet};

/// How a consumer applies subject versions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderingRule {
    /// Every event is an independent fact and must be handled once per ID.
    Incremental,
    /// Older subject snapshots are committed as stale without invoking the handler.
    Snapshot,
}

/// One statically authorized logical-to-physical mapping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteBinding {
    source: String,
    event_type: String,
    route: Option<String>,
    supported_versions: BTreeSet<u64>,
    ordering: OrderingRule,
}

impl RouteBinding {
    pub fn new(
        source: impl Into<String>,
        event_type: impl Into<String>,
        route: Option<&str>,
        supported_versions: impl IntoIterator<Item = u64>,
        ordering: OrderingRule,
    ) -> Self {
        Self {
            source: source.into(),
            event_type: event_type.into(),
            route: route.map(Into::into),
            supported_versions: supported_versions.into_iter().collect(),
            ordering,
        }
    }
}

/// The sole destination and partition key selected for an event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Destination {
    pub stream: String,
    pub topic: String,
    pub partition_key: String,
}

/// A validated dispatch decision passed to the consumer transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Authorization {
    pub destination: Destination,
    pub ordering: OrderingRule,
}

/// Immutable deployment manifest. No request can create or normalize a mapping.
#[derive(Debug, Clone)]
pub struct StaticTopology {
    bindings: BTreeMap<(String, String, Option<String>), RouteBinding>,
}

impl StaticTopology {
    pub fn new(bindings: Vec<RouteBinding>) -> Result<Self, RoutingError> {
        let mut by_key = BTreeMap::new();
        let mut destinations = BTreeSet::new();
        for binding in bindings {
            if binding.source.is_empty()
                || !valid_dotted_name(&binding.event_type)
                || binding
                    .route
                    .as_deref()
                    .is_some_and(|route| !valid_dotted_name(route))
                || binding.supported_versions.is_empty()
                || binding.supported_versions.contains(&0)
            {
                return Err(RoutingError::InvalidName);
            }
            let key = (
                binding.source.clone(),
                binding.event_type.clone(),
                binding.route.clone(),
            );
            if by_key.contains_key(&key) {
                return Err(RoutingError::DuplicateBinding);
            }
            let topic = topic_name(&binding.event_type, binding.route.as_deref());
            if !destinations.insert((binding.source.clone(), topic)) {
                return Err(RoutingError::TopicCollision);
            }
            by_key.insert(key, binding);
        }
        Ok(Self { bindings: by_key })
    }

    /// Authorizes the exact tuple. There is deliberately no wildcard or fallback.
    pub fn authorize(&self, event: &EventEnvelope) -> Result<Authorization, RoutingError> {
        let key = (
            event.source().to_owned(),
            event.event_type().to_owned(),
            event.route().map(str::to_owned),
        );
        let binding = self.bindings.get(&key).ok_or(RoutingError::Unauthorized)?;
        if !binding.supported_versions.contains(&event.event_version()) {
            return Err(RoutingError::UnsupportedVersion(event.event_version()));
        }
        if binding.ordering == OrderingRule::Snapshot && event.subject_version().is_none() {
            return Err(RoutingError::MissingSubjectVersion);
        }
        Ok(Authorization {
            destination: Destination {
                stream: binding.source.clone(),
                topic: topic_name(&binding.event_type, binding.route.as_deref()),
                partition_key: event.subject_id().to_owned(),
            },
            ordering: binding.ordering,
        })
    }
}

fn valid_dotted_name(value: &str) -> bool {
    !value.is_empty() && value.split('.').all(|segment| !segment.is_empty())
}

fn topic_name(event_type: &str, route: Option<&str>) -> String {
    match route {
        Some(route) => format!("{event_type}.{route}"),
        None => event_type.to_owned(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RoutingError {
    #[error("event source, type, and route are not authorized")]
    Unauthorized,
    #[error("unsupported event version: {0}")]
    UnsupportedVersion(u64),
    #[error("snapshot event is missing subject_version")]
    MissingSubjectVersion,
    #[error("two logical bindings map to the same stream and topic")]
    TopicCollision,
    #[error("duplicate static route binding")]
    DuplicateBinding,
    #[error("invalid static source, event type, route, or version set")]
    InvalidName,
}
