use outbox_sdk::protocol::EventEnvelope;
use outbox_sdk::routing::{OrderingRule, RouteBinding, RoutingError, StaticTopology};

fn binding(event_type: &str, route: Option<&str>) -> RouteBinding {
    RouteBinding::new(
        "llm-gateway",
        event_type,
        route,
        [1, 2],
        OrderingRule::Incremental,
    )
}

#[test]
fn exact_source_event_type_route_and_version_select_one_destination() {
    let topology = StaticTopology::new(vec![
        binding("call.succeeded", Some("generation")),
        binding("call.succeeded", Some("agent")),
        RouteBinding::new(
            "task-service",
            "task.completed",
            None,
            [1],
            OrderingRule::Incremental,
        ),
    ])
    .unwrap();
    let routed =
        EventEnvelope::from_bytes(include_bytes!("../fixtures/v1/valid/routed.json")).unwrap();

    let authorized = topology.authorize(&routed).unwrap();
    assert_eq!(authorized.destination.stream, "llm-gateway");
    assert_eq!(authorized.destination.topic, "call.succeeded.generation");
    assert_eq!(authorized.destination.partition_key, "call-123");
    assert_eq!(authorized.ordering, OrderingRule::Incremental);

    let unrouted =
        EventEnvelope::from_bytes(include_bytes!("../fixtures/v1/valid/unrouted.json")).unwrap();
    assert_eq!(
        topology.authorize(&unrouted).unwrap().destination.topic,
        "task.completed"
    );
}

#[test]
fn unknown_source_route_or_event_version_never_reaches_a_handler() {
    let topology =
        StaticTopology::new(vec![binding("call.succeeded", Some("generation"))]).unwrap();
    let routed =
        EventEnvelope::from_bytes(include_bytes!("../fixtures/v1/valid/routed.json")).unwrap();
    let wrong_source = EventEnvelope::from_bytes(
        &String::from_utf8(include_bytes!("../fixtures/v1/valid/routed.json").to_vec())
            .unwrap()
            .replace("llm-gateway", "other-service")
            .into_bytes(),
    )
    .unwrap();
    let no_route = EventEnvelope::from_bytes(
        &String::from_utf8(include_bytes!("../fixtures/v1/valid/routed.json").to_vec())
            .unwrap()
            .replace("\r\n", "\n")
            .replace(",\n  \"route\": \"generation\"", "")
            .into_bytes(),
    )
    .unwrap();

    assert_eq!(
        topology.authorize(&wrong_source).unwrap_err(),
        RoutingError::Unauthorized
    );
    assert_eq!(
        topology.authorize(&no_route).unwrap_err(),
        RoutingError::Unauthorized
    );

    let unknown_version = EventEnvelope::from_bytes(
        &String::from_utf8(include_bytes!("../fixtures/v1/valid/routed.json").to_vec())
            .unwrap()
            .replace("\"event_version\": 2", "\"event_version\": 3")
            .into_bytes(),
    )
    .unwrap();
    assert_eq!(
        topology.authorize(&unknown_version).unwrap_err(),
        RoutingError::UnsupportedVersion(3)
    );
    assert_eq!(routed.event_version(), 2);
}

#[test]
fn physical_topic_collisions_and_duplicate_bindings_are_rejected() {
    let collision = StaticTopology::new(vec![
        binding("call.succeeded.generation", None),
        binding("call.succeeded", Some("generation")),
    ]);
    assert_eq!(collision.unwrap_err(), RoutingError::TopicCollision);

    let duplicate = StaticTopology::new(vec![
        binding("call.succeeded", Some("generation")),
        binding("call.succeeded", Some("generation")),
    ]);
    assert_eq!(duplicate.unwrap_err(), RoutingError::DuplicateBinding);
}

#[test]
fn malformed_static_names_and_snapshot_without_version_are_rejected() {
    for (event_type, route) in [("call..succeeded", None), ("call.succeeded", Some("a..b"))] {
        assert_eq!(
            StaticTopology::new(vec![binding(event_type, route)]).unwrap_err(),
            RoutingError::InvalidName
        );
    }

    let snapshot = StaticTopology::new(vec![RouteBinding::new(
        "llm-gateway",
        "call.succeeded",
        Some("generation"),
        [1, 2],
        OrderingRule::Snapshot,
    )])
    .unwrap();
    let without_version = EventEnvelope::from_bytes(
        &String::from_utf8(include_bytes!("../fixtures/v1/valid/routed.json").to_vec())
            .unwrap()
            .replace("\r\n", "\n")
            .replace(",\n  \"subject_version\": 7", "")
            .into_bytes(),
    )
    .unwrap();
    assert_eq!(
        snapshot.authorize(&without_version).unwrap_err(),
        RoutingError::MissingSubjectVersion
    );
}
