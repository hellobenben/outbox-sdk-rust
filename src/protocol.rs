//! Version 1 immutable event envelope protocol.

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::fmt;
use uuid::{Uuid, Version};

/// The vendored JSON Schema for this exact protocol implementation.
pub const EVENT_ENVELOPE_SCHEMA: &str = include_str!("../schemas/v1/event-envelope.schema.json");

const FIELDS: [&str; 12] = [
    "event_id",
    "event_type",
    "source",
    "subject_id",
    "correlation_id",
    "event_version",
    "occurred_at",
    "payload",
    "route",
    "trace_id",
    "causation_id",
    "subject_version",
];

/// Input for a new event. The event ID is supplied explicitly by the caller.
#[derive(Clone, Debug, PartialEq)]
pub struct EventDraft {
    pub event_type: String,
    pub source: String,
    pub subject_id: String,
    pub correlation_id: String,
    pub event_version: u64,
    pub occurred_at: DateTime<Utc>,
    pub payload: Value,
    pub route: Option<String>,
    pub trace_id: Option<String>,
    pub causation_id: Option<Uuid>,
    pub subject_version: Option<u64>,
}

/// Input for an event derived directly from another event.
#[derive(Clone, Debug, PartialEq)]
pub struct DerivedDraft {
    pub event_type: String,
    pub source: String,
    pub subject_id: String,
    pub event_version: u64,
    pub occurred_at: DateTime<Utc>,
    pub payload: Value,
    pub route: Option<String>,
    /// `None` inherits the parent's trace ID.
    pub trace_id: Option<String>,
    pub subject_version: Option<u64>,
}

/// A validated v1 envelope and its immutable original JSON bytes.
#[derive(Clone, PartialEq)]
pub struct EventEnvelope {
    event_id: Uuid,
    event_type: String,
    source: String,
    subject_id: String,
    correlation_id: String,
    event_version: u64,
    occurred_at: DateTime<Utc>,
    payload: Value,
    route: Option<String>,
    trace_id: Option<String>,
    causation_id: Option<Uuid>,
    subject_version: Option<u64>,
    original: Box<[u8]>,
}

impl fmt::Debug for EventEnvelope {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EventEnvelope")
            .field("event_id", &self.event_id)
            .field("event_type", &self.event_type)
            .field("source", &self.source)
            .field("subject_id", &self.subject_id)
            .field("event_version", &self.event_version)
            .finish_non_exhaustive()
    }
}

impl EventEnvelope {
    /// Decodes UTF-8 JSON and validates every v1 field without normalizing the input.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ProtocolError> {
        let value: Value =
            serde_json::from_slice(bytes).map_err(|_| ProtocolError::MalformedJson)?;
        let object = value.as_object().ok_or(ProtocolError::MalformedJson)?;
        for name in object.keys() {
            if !FIELDS.contains(&name.as_str()) {
                return Err(ProtocolError::UnknownField(name.clone()));
            }
        }

        let event_id_text = required_string(object, "event_id")?;
        let event_id = Uuid::parse_str(&event_id_text)
            .ok()
            .filter(|id| id.get_version() == Some(Version::SortRand))
            .ok_or(ProtocolError::InvalidField("event_id"))?;
        let occurred_text = required_string(object, "occurred_at")?;
        let occurred_at = if occurred_text.ends_with('Z') {
            DateTime::parse_from_rfc3339(&occurred_text)
                .map(|time| time.with_timezone(&Utc))
                .map_err(|_| ProtocolError::InvalidField("occurred_at"))?
        } else {
            return Err(ProtocolError::InvalidField("occurred_at"));
        };
        let payload = object
            .get("payload")
            .ok_or(ProtocolError::MissingField("payload"))?
            .clone();
        if !payload.is_object() {
            return Err(ProtocolError::InvalidField("payload"));
        }
        let event_version = positive_integer(object, "event_version")?;
        let subject_version = match object.get("subject_version") {
            Some(value) => Some(
                value
                    .as_u64()
                    .ok_or(ProtocolError::InvalidField("subject_version"))?,
            ),
            None => None,
        };
        let causation_id = match optional_string(object, "causation_id")? {
            Some(value) => Some(
                Uuid::parse_str(&value).map_err(|_| ProtocolError::InvalidField("causation_id"))?,
            ),
            None => None,
        };

        Ok(Self {
            event_id,
            event_type: required_string(object, "event_type")?,
            source: required_string(object, "source")?,
            subject_id: required_string(object, "subject_id")?,
            correlation_id: required_string(object, "correlation_id")?,
            event_version,
            occurred_at,
            payload,
            route: optional_string(object, "route")?,
            trace_id: optional_string(object, "trace_id")?,
            causation_id,
            subject_version,
            original: bytes.to_vec().into_boxed_slice(),
        })
    }

    /// Creates an envelope using a caller-supplied UUIDv7 and timestamp.
    pub fn new(event_id: Uuid, draft: EventDraft) -> Result<Self, ProtocolError> {
        let mut object = Map::new();
        object.insert("event_id".to_owned(), json!(event_id.to_string()));
        object.insert("event_type".to_owned(), json!(draft.event_type));
        object.insert("source".to_owned(), json!(draft.source));
        object.insert("subject_id".to_owned(), json!(draft.subject_id));
        object.insert("correlation_id".to_owned(), json!(draft.correlation_id));
        object.insert("event_version".to_owned(), json!(draft.event_version));
        object.insert(
            "occurred_at".to_owned(),
            json!(
                draft
                    .occurred_at
                    .to_rfc3339_opts(SecondsFormat::AutoSi, true)
            ),
        );
        object.insert("payload".to_owned(), draft.payload);
        insert_optional(&mut object, "route", draft.route);
        insert_optional(&mut object, "trace_id", draft.trace_id);
        if let Some(id) = draft.causation_id {
            object.insert("causation_id".to_owned(), json!(id.to_string()));
        }
        if let Some(version) = draft.subject_version {
            object.insert("subject_version".to_owned(), json!(version));
        }
        let bytes =
            serde_json::to_vec(&Value::Object(object)).map_err(|_| ProtocolError::MalformedJson)?;
        Self::from_bytes(&bytes)
    }

    /// Creates a directly derived event, preserving correlation and trace context.
    pub fn derive_event(&self, event_id: Uuid, draft: DerivedDraft) -> Result<Self, ProtocolError> {
        Self::new(
            event_id,
            EventDraft {
                event_type: draft.event_type,
                source: draft.source,
                subject_id: draft.subject_id,
                correlation_id: self.correlation_id.clone(),
                event_version: draft.event_version,
                occurred_at: draft.occurred_at,
                payload: draft.payload,
                route: draft.route,
                trace_id: draft.trace_id.or_else(|| self.trace_id.clone()),
                causation_id: Some(self.event_id),
                subject_version: draft.subject_version,
            },
        )
    }

    #[must_use]
    pub const fn event_id(&self) -> Uuid {
        self.event_id
    }

    #[must_use]
    pub fn event_type(&self) -> &str {
        &self.event_type
    }

    #[must_use]
    pub fn source(&self) -> &str {
        &self.source
    }

    #[must_use]
    pub fn subject_id(&self) -> &str {
        &self.subject_id
    }

    #[must_use]
    pub fn correlation_id(&self) -> &str {
        &self.correlation_id
    }

    #[must_use]
    pub const fn event_version(&self) -> u64 {
        self.event_version
    }

    #[must_use]
    pub const fn occurred_at(&self) -> DateTime<Utc> {
        self.occurred_at
    }

    #[must_use]
    pub const fn payload(&self) -> &Value {
        &self.payload
    }

    #[must_use]
    pub fn route(&self) -> Option<&str> {
        self.route.as_deref()
    }

    #[must_use]
    pub fn trace_id(&self) -> Option<&str> {
        self.trace_id.as_deref()
    }

    #[must_use]
    pub const fn causation_id(&self) -> Option<Uuid> {
        self.causation_id
    }

    #[must_use]
    pub const fn subject_version(&self) -> Option<u64> {
        self.subject_version
    }

    /// Original UTF-8 JSON bytes. Replays and persistence use these bytes unchanged.
    #[must_use]
    pub const fn original_bytes(&self) -> &[u8] {
        &self.original
    }

    /// SHA-256 of the original bytes, used to detect same-ID/different-content conflicts.
    #[must_use]
    pub fn fingerprint(&self) -> [u8; 32] {
        Sha256::digest(&self.original).into()
    }
}

fn insert_optional(object: &mut Map<String, Value>, name: &str, value: Option<String>) {
    if let Some(value) = value {
        object.insert(name.to_owned(), json!(value));
    }
}

fn required_string(
    object: &Map<String, Value>,
    name: &'static str,
) -> Result<String, ProtocolError> {
    let value = object
        .get(name)
        .ok_or(ProtocolError::MissingField(name))?
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or(ProtocolError::InvalidField(name))?;
    Ok(value.to_owned())
}

fn optional_string(
    object: &Map<String, Value>,
    name: &'static str,
) -> Result<Option<String>, ProtocolError> {
    object
        .get(name)
        .map(|value| {
            value
                .as_str()
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
                .ok_or(ProtocolError::InvalidField(name))
        })
        .transpose()
}

fn positive_integer(object: &Map<String, Value>, name: &'static str) -> Result<u64, ProtocolError> {
    object
        .get(name)
        .ok_or(ProtocolError::MissingField(name))?
        .as_u64()
        .filter(|value| *value > 0)
        .ok_or(ProtocolError::InvalidField(name))
}

/// Typed protocol rejection errors. Driver details never cross this boundary.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProtocolError {
    #[error("malformed JSON envelope")]
    MalformedJson,
    #[error("missing required field: {0}")]
    MissingField(&'static str),
    #[error("invalid field: {0}")]
    InvalidField(&'static str),
    #[error("unknown envelope field: {0}")]
    UnknownField(String),
}
