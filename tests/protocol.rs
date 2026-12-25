use chrono::{DateTime, SecondsFormat, Utc};
use outbox_sdk::protocol::{DerivedDraft, EventDraft, EventEnvelope, ProtocolError};
use serde_json::{Value, json};
use uuid::{Uuid, Version};

const ROUTED: &[u8] = include_bytes!("../fixtures/v1/valid/routed.json");
const UNROUTED: &[u8] = include_bytes!("../fixtures/v1/valid/unrouted.json");
const SCHEMA: &str = include_str!("../schemas/v1/event-envelope.schema.json");

#[test]
fn rejects_an_envelope_without_event_id() {
    let input = br#"{
        "event_type":"call.succeeded",
        "source":"llm-gateway",
        "subject_id":"call-1",
        "correlation_id":"corr-1",
        "event_version":1,
        "occurred_at":"2026-12-24T08:00:00Z",
        "payload":{}
    }"#;

    let error = EventEnvelope::from_bytes(input).expect_err("event_id is required");

    assert_eq!(error, ProtocolError::MissingField("event_id"));
}

#[test]
fn valid_fixtures_match_the_vendored_schema_and_preserve_original_bytes() {
    let schema: Value = serde_json::from_str(SCHEMA).unwrap();
    let validator = jsonschema::validator_for(&schema).unwrap();

    for bytes in [ROUTED, UNROUTED] {
        let value: Value = serde_json::from_slice(bytes).unwrap();
        assert!(validator.is_valid(&value));
        let envelope = EventEnvelope::from_bytes(bytes).unwrap();
        assert_eq!(envelope.original_bytes(), bytes);
        assert_eq!(envelope.event_id().get_version(), Some(Version::SortRand));
        assert_eq!(envelope.fingerprint(), envelope.clone().fingerprint());
    }

    let routed = EventEnvelope::from_bytes(ROUTED).unwrap();
    assert_eq!(routed.event_type(), "call.succeeded");
    assert_eq!(routed.source(), "llm-gateway");
    assert_eq!(routed.subject_id(), "call-123");
    assert_eq!(routed.correlation_id(), "corr-456");
    assert_eq!(routed.event_version(), 2);
    assert_eq!(routed.route(), Some("generation"));
    assert_eq!(routed.trace_id(), Some("trace-789"));
    assert_eq!(routed.subject_version(), Some(7));
    assert_eq!(
        routed
            .occurred_at()
            .to_rfc3339_opts(SecondsFormat::Micros, true),
        "2026-12-24T08:00:00.123456Z"
    );
    assert_eq!(routed.payload()["result"], "complete");
}

#[test]
fn negative_fixtures_are_rejected_by_schema_and_typed_decoder() {
    let schema: Value = serde_json::from_str(SCHEMA).unwrap();
    let validator = jsonschema::validator_for(&schema).unwrap();
    let cases: [(&[u8], ProtocolError); 9] = [
        (
            include_bytes!("../fixtures/v1/invalid/uuid-v4.json"),
            ProtocolError::InvalidField("event_id"),
        ),
        (
            include_bytes!("../fixtures/v1/invalid/empty-source.json"),
            ProtocolError::InvalidField("source"),
        ),
        (
            include_bytes!("../fixtures/v1/invalid/zero-version.json"),
            ProtocolError::InvalidField("event_version"),
        ),
        (
            include_bytes!("../fixtures/v1/invalid/offset-time.json"),
            ProtocolError::InvalidField("occurred_at"),
        ),
        (
            include_bytes!("../fixtures/v1/invalid/array-payload.json"),
            ProtocolError::InvalidField("payload"),
        ),
        (
            include_bytes!("../fixtures/v1/invalid/empty-route.json"),
            ProtocolError::InvalidField("route"),
        ),
        (
            include_bytes!("../fixtures/v1/invalid/negative-subject-version.json"),
            ProtocolError::InvalidField("subject_version"),
        ),
        (
            include_bytes!("../fixtures/v1/invalid/delivery-field.json"),
            ProtocolError::UnknownField("delivery_id".to_owned()),
        ),
        (
            include_bytes!("../fixtures/v1/invalid/bad-causation.json"),
            ProtocolError::InvalidField("causation_id"),
        ),
    ];

    for (bytes, expected) in cases {
        let value: Value = serde_json::from_slice(bytes).unwrap();
        assert!(!validator.is_valid(&value), "schema accepted {value}");
        assert_eq!(EventEnvelope::from_bytes(bytes).unwrap_err(), expected);
    }

    assert_eq!(
        EventEnvelope::from_bytes(b"not json").unwrap_err(),
        ProtocolError::MalformedJson
    );
}

fn draft() -> EventDraft {
    EventDraft {
        event_type: "call.succeeded".to_owned(),
        source: "llm-gateway".to_owned(),
        subject_id: "call-1".to_owned(),
        correlation_id: "corr-1".to_owned(),
        event_version: 1,
        occurred_at: DateTime::parse_from_rfc3339("2026-12-24T08:00:00Z")
            .unwrap()
            .with_timezone(&Utc),
        payload: json!({"ok": true}),
        route: Some("generation".to_owned()),
        trace_id: Some("trace-1".to_owned()),
        causation_id: None,
        subject_version: Some(1),
    }
}

#[test]
fn creation_uses_caller_supplied_uuid_v7_and_utc_time() {
    let id = Uuid::now_v7();
    let envelope = EventEnvelope::new(id, draft()).unwrap();

    assert_eq!(envelope.event_id(), id);
    assert_eq!(envelope.event_id().get_version(), Some(Version::SortRand));
    assert_eq!(envelope.correlation_id(), "corr-1");
    assert_eq!(envelope.causation_id(), None);

    let reparsed = EventEnvelope::from_bytes(envelope.original_bytes()).unwrap();
    assert_eq!(reparsed, envelope);
}

#[test]
fn derived_event_has_a_new_id_and_direct_upstream() {
    let parent = EventEnvelope::new(Uuid::now_v7(), draft()).unwrap();
    let child_id = Uuid::now_v7();
    let child = parent
        .derive_event(
            child_id,
            DerivedDraft {
                event_type: "generation.recorded".to_owned(),
                source: "generation-service".to_owned(),
                subject_id: parent.subject_id().to_owned(),
                event_version: 1,
                occurred_at: Utc::now(),
                payload: json!({"recorded": true}),
                route: None,
                trace_id: None,
                subject_version: None,
            },
        )
        .unwrap();

    assert_eq!(child.event_id(), child_id);
    assert_ne!(child.event_id(), parent.event_id());
    assert_eq!(child.correlation_id(), parent.correlation_id());
    assert_eq!(child.causation_id(), Some(parent.event_id()));
    assert_eq!(child.trace_id(), parent.trace_id());
}
