#![cfg(feature = "postgres")]

use outbox_sdk::postgres::{OutboxWriter, PostgresError};
use outbox_sdk::protocol::EventEnvelope;
use outbox_sdk::routing::{OrderingRule, RouteBinding, StaticTopology};
use sea_orm::{
    ConnectOptions, ConnectionTrait, Database, DatabaseConnection, DatabaseTransaction, DbBackend,
    Statement, TransactionTrait,
};
use std::time::Duration;
use uuid::Uuid;

fn with_new_id(template: &EventEnvelope) -> EventEnvelope {
    let bytes = String::from_utf8(template.original_bytes().to_vec())
        .unwrap()
        .replace(
            &template.event_id().to_string(),
            &Uuid::now_v7().to_string(),
        );
    EventEnvelope::from_bytes(bytes.as_bytes()).unwrap()
}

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

async fn isolated_pool() -> (DatabaseConnection, DatabaseConnection, String) {
    let url =
        std::env::var("OUTBOX_TEST_POSTGRES_URL").expect("OUTBOX_TEST_POSTGRES_URL must be set");
    let admin = Database::connect(&url).await.unwrap();
    let schema = format!("outbox_test_{}", Uuid::now_v7().simple());
    admin
        .execute_unprepared(&format!("CREATE SCHEMA \"{schema}\""))
        .await
        .unwrap();

    let mut options = ConnectOptions::new(url);
    options.set_schema_search_path(&schema).sqlx_logging(false);
    let pool = Database::connect(options).await.unwrap();

    pool.execute_unprepared(
        "CREATE TABLE outbox_event (
            event_id uuid PRIMARY KEY,
            envelope bytea NOT NULL,
            content_hash bytea NOT NULL,
            event_type text NOT NULL CHECK (length(event_type) > 0),
            source text NOT NULL CHECK (length(source) > 0),
            subject_id text NOT NULL CHECK (length(subject_id) > 0),
            correlation_id text NOT NULL CHECK (length(correlation_id) > 0),
            route text,
            event_version integer NOT NULL CHECK (event_version > 0),
            occurred_at timestamptz NOT NULL,
            stream text NOT NULL,
            topic text NOT NULL,
            status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','publishing','published','failed')),
            retry_count integer NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
            version bigint NOT NULL DEFAULT 0,
            lease_owner text,
            lease_until timestamptz,
            next_attempt_at timestamptz NOT NULL DEFAULT now(),
            last_error text,
            published_at timestamptz,
            observation_version bigint NOT NULL DEFAULT 1,
            reported_observation_version bigint NOT NULL DEFAULT 0,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now(),
            CHECK (reported_observation_version <= observation_version)
        )",
    )
    .await
    .unwrap();
    pool.execute_unprepared(include_str!(
        "../schema/postgresql/2026-12-31_001_event_source.sql"
    ))
    .await
    .unwrap();
    pool.execute_unprepared("CREATE TABLE business_parent (id uuid PRIMARY KEY)")
        .await
        .unwrap();
    pool.execute_unprepared(
        "CREATE TABLE business_event (
            id uuid PRIMARY KEY,
            parent_id uuid NOT NULL,
            CONSTRAINT valid_parent FOREIGN KEY (parent_id) REFERENCES business_parent(id)
                DEFERRABLE INITIALLY DEFERRED
        )",
    )
    .await
    .unwrap();

    (pool, admin, schema)
}

async fn count(pool: &DatabaseConnection, table: &str) -> i64 {
    let statement = match table {
        "outbox_event" => "SELECT count(*) AS count FROM outbox_event",
        "business_event" => "SELECT count(*) AS count FROM business_event",
        _ => panic!("test count table is not allowlisted"),
    };
    pool.query_one_raw(Statement::from_string(DbBackend::Postgres, statement))
        .await
        .unwrap()
        .unwrap()
        .try_get::<i64>("", "count")
        .unwrap()
}

async fn insert_business(tx: &DatabaseTransaction, id: Uuid, valid_parent: bool) {
    let parent = if valid_parent { id } else { Uuid::now_v7() };
    if valid_parent {
        tx.execute_unprepared(&format!(
            "INSERT INTO business_parent (id) VALUES ('{parent}')"
        ))
        .await
        .unwrap();
    }
    tx.execute_unprepared(&format!(
        "INSERT INTO business_event (id, parent_id) VALUES ('{id}', '{parent}')"
    ))
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires OUTBOX_TEST_POSTGRES_URL for a disposable database"]
async fn transaction_lifecycle_batch_conflicts_and_cancellation() {
    let (pool, admin, schema) = isolated_pool().await;
    let plain = OutboxWriter::new(topology());
    let routed =
        EventEnvelope::from_bytes(include_bytes!("../fixtures/v1/valid/routed.json")).unwrap();
    let unrouted =
        EventEnvelope::from_bytes(include_bytes!("../fixtures/v1/valid/unrouted.json")).unwrap();

    let first = "00-11111111111111111111111111111111-2222222222222222-01";
    let second = "00-33333333333333333333333333333333-4444444444444444-00";
    use outbox_sdk::postgres::Source;
    let writer = plain.clone().with_sources([
        (routed.event_id(), Source::new(first, Some("k=fixture"))),
        (unrouted.event_id(), Source::new(second, None)),
    ]);

    // Same ID is reused when content is identical; different content conflicts, and the rejected
    // batch leaves no rows inside the host transaction.
    let conflict_tx = pool.begin().await.unwrap();
    writer.write(&conflict_tx, &routed).await.unwrap();
    writer.write(&conflict_tx, &routed).await.unwrap();
    let changed = String::from_utf8(routed.original_bytes().to_vec())
        .unwrap()
        .replace("\"attempt\": 1", "\"attempt\": 2");
    let changed = EventEnvelope::from_bytes(changed.as_bytes()).unwrap();
    assert!(matches!(
        writer.write(&conflict_tx, &changed).await,
        Err(PostgresError::Conflict(id)) if id == routed.event_id()
    ));
    conflict_tx.rollback().await.unwrap();
    assert_eq!(count(&pool, "outbox_event").await, 0);

    // A committed batch persists every event byte-identically.
    let committed = pool.begin().await.unwrap();
    insert_business(&committed, Uuid::now_v7(), true).await;
    writer
        .write_batch(&committed, &[routed.clone(), unrouted.clone()])
        .await
        .unwrap();
    plain.write(&committed, &routed).await.unwrap();
    assert_eq!(count(&pool, "outbox_event").await, 0);
    committed.commit().await.unwrap();
    assert_eq!(count(&pool, "outbox_event").await, 2);
    let stored = pool
        .query_one_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT envelope,traceparent,tracestate,content_hash FROM outbox_event WHERE event_id = $1",
            [routed.event_id().into()],
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.try_get::<String>("", "traceparent").unwrap(), first);
    assert_eq!(
        stored.try_get::<String>("", "tracestate").unwrap(),
        "k=fixture"
    );
    assert_eq!(
        stored.try_get::<Vec<u8>>("", "content_hash").unwrap(),
        routed.fingerprint()
    );
    assert_eq!(
        pool.query_one_raw(Statement::from_string(
            DbBackend::Postgres,
            "SELECT count(distinct traceparent) AS total FROM outbox_event"
        ))
        .await
        .unwrap()
        .unwrap()
        .try_get::<i64>("", "total")
        .unwrap(),
        2
    );
    assert_eq!(
        stored.try_get::<Vec<u8>>("", "envelope").unwrap(),
        routed.original_bytes()
    );

    // A host rollback discards the event and the business row together.
    let rolled_back = pool.begin().await.unwrap();
    insert_business(&rolled_back, Uuid::now_v7(), true).await;
    writer
        .write(&rolled_back, &with_new_id(&unrouted))
        .await
        .unwrap();
    rolled_back.rollback().await.unwrap();
    assert_eq!(count(&pool, "outbox_event").await, 2);
    assert_eq!(count(&pool, "business_event").await, 1);

    // A commit failure at the business constraint discards both writes.
    let commit_failure = pool.begin().await.unwrap();
    insert_business(&commit_failure, Uuid::now_v7(), false).await;
    writer
        .write(&commit_failure, &with_new_id(&routed))
        .await
        .unwrap();
    assert!(commit_failure.commit().await.is_err());
    assert_eq!(count(&pool, "outbox_event").await, 2);
    assert_eq!(count(&pool, "business_event").await, 1);

    // A blocked write is cancellable without committing anything.
    let blocker = pool.begin().await.unwrap();
    blocker
        .execute_unprepared("LOCK TABLE outbox_event IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap();
    let cancelled = pool.begin().await.unwrap();
    let cancelled_event = with_new_id(&unrouted);
    let write = writer.write(&cancelled, &cancelled_event);
    assert!(
        tokio::time::timeout(Duration::from_millis(150), write)
            .await
            .is_err()
    );
    blocker.rollback().await.unwrap();
    cancelled.rollback().await.unwrap();
    assert_eq!(count(&pool, "outbox_event").await, 2);

    pool.close().await.unwrap();
    admin
        .execute_unprepared(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
        .await
        .unwrap();
    admin.close().await.unwrap();
}
