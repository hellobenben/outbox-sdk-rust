#![cfg(feature = "postgres")]

use async_trait::async_trait;
use outbox_sdk::consumer::{
    Consumer, ConsumerError, Handler, HandlerError, Record, RetryPolicy, Source, SourceError,
    TransactionProvider,
};
use outbox_sdk::protocol::EventEnvelope;
use outbox_sdk::routing::{OrderingRule, RouteBinding, StaticTopology};
use sea_orm::{DatabaseTransaction, DbBackend, MockDatabase, TransactionTrait, Value};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use uuid::Uuid;

fn topology() -> StaticTopology {
    StaticTopology::new(vec![
        RouteBinding::new(
            "llm-gateway",
            "call.succeeded",
            Some("generation"),
            [1, 2],
            OrderingRule::Incremental,
        ),
        RouteBinding::new(
            "task-service",
            "task.completed",
            None,
            [1],
            OrderingRule::Incremental,
        ),
    ])
    .unwrap()
}

fn event_id_row(id: Uuid) -> BTreeMap<String, Value> {
    // RETURNING for the composite inbox primary key (consumer, event_id); the mock must provide
    // every primary-key column because SeaORM decodes the whole key tuple.
    let mut row = BTreeMap::new();
    row.insert(
        "consumer".to_owned(),
        Value::from("generation-service".to_owned()),
    );
    row.insert("event_id".to_owned(), Value::from(id));
    row
}

fn inbox_row(id: Uuid, envelope: Vec<u8>, content_hash: Vec<u8>) -> BTreeMap<String, Value> {
    // A full inbox_event row for the conflict re-read; SeaORM deserializes every model column.
    let mut row = BTreeMap::new();
    row.insert(
        "consumer".to_owned(),
        Value::from("generation-service".to_owned()),
    );
    row.insert("event_id".to_owned(), Value::from(id));
    row.insert("envelope".to_owned(), Value::from(envelope));
    row.insert("content_hash".to_owned(), Value::from(content_hash));
    row.insert("status".to_owned(), Value::from("processed".to_owned()));
    row.insert("stream".to_owned(), Value::from("llm-gateway".to_owned()));
    row.insert(
        "topic".to_owned(),
        Value::from("call.succeeded.generation".to_owned()),
    );
    row.insert("partition_id".to_owned(), Value::from(0i32));
    row.insert("source_offset".to_owned(), Value::from(0i64));
    row.insert("detail".to_owned(), Value::from(None::<String>));
    row.insert("observation_version".to_owned(), Value::from(1i64));
    row.insert("reported_observation_version".to_owned(), Value::from(0i64));
    let timestamp = Value::from(chrono::DateTime::<chrono::FixedOffset>::default());
    row.insert("created_at".to_owned(), timestamp.clone());
    row.insert("updated_at".to_owned(), timestamp);
    row
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Position(u32, u64);

struct FakeSource {
    records: VecDeque<Record<Position>>,
    committed: Vec<Position>,
    rewinds: usize,
}

#[async_trait]
impl Source for FakeSource {
    type Position = Position;

    fn stream(&self) -> &str {
        "llm-gateway"
    }

    fn topic(&self) -> &str {
        "call.succeeded.generation"
    }

    async fn poll(&mut self) -> Result<Option<Record<Position>>, SourceError> {
        Ok(self.records.pop_front())
    }

    async fn commit(&mut self, position: Position) -> Result<(), SourceError> {
        self.committed.push(position);
        Ok(())
    }

    async fn rewind(&mut self) -> Result<(), SourceError> {
        self.rewinds += 1;
        Ok(())
    }
}

struct RecordingHandler {
    calls: Arc<Mutex<Vec<Uuid>>>,
    failure: Option<HandlerError>,
}

impl RecordingHandler {
    fn ok() -> Self {
        Self {
            calls: Arc::new(Mutex::new(Vec::new())),
            failure: None,
        }
    }

    fn failing(failure: HandlerError) -> Self {
        Self {
            calls: Arc::new(Mutex::new(Vec::new())),
            failure: Some(failure),
        }
    }

    fn calls(&self) -> Vec<Uuid> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl Handler for RecordingHandler {
    async fn handle(
        &self,
        _transaction: &DatabaseTransaction,
        event: &EventEnvelope,
    ) -> Result<Vec<EventEnvelope>, HandlerError> {
        self.calls.lock().unwrap().push(event.event_id());
        if let Some(failure) = &self.failure {
            return Err(failure.clone());
        }
        Ok(Vec::new())
    }
}

struct MockProvider {
    db: sea_orm::DatabaseConnection,
}

#[async_trait]
impl TransactionProvider for MockProvider {
    async fn begin(&self) -> Result<DatabaseTransaction, ConsumerError> {
        ACTIVE.with(|value| assert_eq!(value, PARENT));
        self.db.begin().await.map_err(|_| ConsumerError::Begin)
    }
}

const PARENT: &str = "00-11111111111111111111111111111111-aaaaaaaaaaaaaaaa-01";
tokio::task_local! { static ACTIVE: String; }
struct TestScope;
impl outbox_sdk::consumer::DeliveryScope for TestScope {
    fn wrap<'a>(
        &'a self,
        metadata: Option<&outbox_sdk::postgres::Source>,
        work: outbox_sdk::consumer::DeliveryFuture<'a>,
    ) -> outbox_sdk::consumer::DeliveryFuture<'a> {
        let parent = metadata.unwrap().fields().0.to_owned();
        Box::pin(ACTIVE.scope(parent, work))
    }
}

fn record(payload: &[u8], partition_id: u32, offset: u64) -> Record<Position> {
    Record {
        partition_id,
        offset,
        payload: payload.to_vec().into_boxed_slice(),
        position: Position(partition_id, offset),
        provenance: outbox_sdk::postgres::Source::new(PARENT, None),
    }
}

async fn run_for(
    source: &mut FakeSource,
    handler: &RecordingHandler,
    provider: &MockProvider,
    policy: RetryPolicy,
    group: &str,
) {
    let consumer = Consumer::new(group.to_owned(), topology(), policy).with_scope(TestScope);
    let _ = tokio::time::timeout(
        Duration::from_millis(200),
        consumer.run(source, handler, provider),
    )
    .await;
    assert!(ACTIVE.try_with(|_| ()).is_err());
}

#[tokio::test]
async fn new_event_runs_handler_once_and_commits_after_commit() {
    let routed =
        EventEnvelope::from_bytes(include_bytes!("../fixtures/v1/valid/routed.json")).unwrap();
    let fingerprint = routed.fingerprint().to_vec();
    let db = MockDatabase::new(DbBackend::Postgres)
        .append_query_results(vec![vec![event_id_row(routed.event_id())]])
        .into_connection();

    let mut source = FakeSource {
        records: VecDeque::from([record(routed.original_bytes(), 0, 0)]),
        committed: Vec::new(),
        rewinds: 0,
    };
    let handler = RecordingHandler::ok();
    let provider = MockProvider { db };
    let policy = RetryPolicy {
        max_attempts: 1,
        backoff: Duration::from_millis(1),
        quarantine_continue: false,
    };

    run_for(
        &mut source,
        &handler,
        &provider,
        policy,
        "generation-service",
    )
    .await;

    assert_eq!(handler.calls(), vec![routed.event_id()]);
    assert_eq!(source.committed, vec![Position(0, 0)]);
    assert_eq!(source.rewinds, 0);
    let _ = fingerprint;
}

#[tokio::test]
async fn duplicate_redelivery_skips_the_handler() {
    let routed =
        EventEnvelope::from_bytes(include_bytes!("../fixtures/v1/valid/routed.json")).unwrap();
    let content_hash = routed.fingerprint().to_vec();
    let db = MockDatabase::new(DbBackend::Postgres)
        .append_query_results(vec![
            vec![event_id_row(routed.event_id())],
            Vec::<BTreeMap<String, Value>>::new(),
            vec![inbox_row(
                routed.event_id(),
                routed.original_bytes().to_vec(),
                content_hash,
            )],
        ])
        .into_connection();

    let mut source = FakeSource {
        records: VecDeque::from([
            record(routed.original_bytes(), 0, 0),
            record(routed.original_bytes(), 0, 1),
        ]),
        committed: Vec::new(),
        rewinds: 0,
    };
    let handler = RecordingHandler::ok();
    let provider = MockProvider { db };
    let policy = RetryPolicy {
        max_attempts: 1,
        backoff: Duration::from_millis(1),
        quarantine_continue: false,
    };

    run_for(
        &mut source,
        &handler,
        &provider,
        policy,
        "generation-service",
    )
    .await;

    assert_eq!(handler.calls(), vec![routed.event_id()]);
    assert_eq!(source.committed, vec![Position(0, 0), Position(0, 1)]);
}

#[tokio::test]
async fn unauthorized_event_never_reaches_the_handler() {
    let unauthorized = EventEnvelope::from_bytes(
        String::from_utf8(include_bytes!("../fixtures/v1/valid/unrouted.json").to_vec())
            .unwrap()
            .replace("task-service", "other-service")
            .as_bytes(),
    )
    .unwrap();
    let db = MockDatabase::new(DbBackend::Postgres)
        .append_query_results(vec![Vec::<BTreeMap<String, Value>>::new()])
        .into_connection();

    let mut source = FakeSource {
        records: VecDeque::from([record(unauthorized.original_bytes(), 1, 0)]),
        committed: Vec::new(),
        rewinds: 0,
    };
    let handler = RecordingHandler::ok();
    let provider = MockProvider { db };
    let policy = RetryPolicy {
        max_attempts: 1,
        backoff: Duration::from_millis(1),
        quarantine_continue: false,
    };

    run_for(
        &mut source,
        &handler,
        &provider,
        policy,
        "generation-service",
    )
    .await;

    assert!(handler.calls().is_empty());
    assert!(
        source.committed.is_empty(),
        "strong order blocks the offset"
    );
}

#[tokio::test]
async fn permanent_failure_quarantines_without_committing() {
    let routed =
        EventEnvelope::from_bytes(include_bytes!("../fixtures/v1/valid/routed.json")).unwrap();
    let db = MockDatabase::new(DbBackend::Postgres)
        .append_query_results(vec![
            vec![event_id_row(routed.event_id())],
            Vec::<BTreeMap<String, Value>>::new(),
        ])
        .into_connection();

    let mut source = FakeSource {
        records: VecDeque::from([record(routed.original_bytes(), 0, 0)]),
        committed: Vec::new(),
        rewinds: 0,
    };
    let handler = RecordingHandler::failing(HandlerError::Permanent("rejected".to_owned()));
    let provider = MockProvider { db };
    let policy = RetryPolicy {
        max_attempts: 1,
        backoff: Duration::from_millis(1),
        quarantine_continue: false,
    };

    run_for(
        &mut source,
        &handler,
        &provider,
        policy,
        "generation-service",
    )
    .await;

    assert_eq!(handler.calls(), vec![routed.event_id()]);
    assert!(source.committed.is_empty());
    assert_eq!(source.rewinds, 0, "permanent failure is not retried");
}

#[tokio::test]
async fn retryable_failure_rewinds_then_quarantines_after_budget() {
    let routed =
        EventEnvelope::from_bytes(include_bytes!("../fixtures/v1/valid/routed.json")).unwrap();
    let db = MockDatabase::new(DbBackend::Postgres)
        .append_query_results(vec![
            vec![event_id_row(routed.event_id())],
            vec![event_id_row(routed.event_id())],
            Vec::<BTreeMap<String, Value>>::new(),
        ])
        .into_connection();

    let mut source = FakeSource {
        records: VecDeque::from([record(routed.original_bytes(), 0, 0)]),
        committed: Vec::new(),
        rewinds: 0,
    };
    let handler = RecordingHandler::failing(HandlerError::Retryable("busy".to_owned()));
    let provider = MockProvider { db };
    let policy = RetryPolicy {
        max_attempts: 1,
        backoff: Duration::from_millis(1),
        quarantine_continue: false,
    };

    run_for(
        &mut source,
        &handler,
        &provider,
        policy,
        "generation-service",
    )
    .await;

    assert_eq!(
        handler.calls().len(),
        2,
        "retried once before the budget ran out"
    );
    assert_eq!(source.rewinds, 1);
    assert!(source.committed.is_empty());
}
