#![cfg(feature = "postgres")]

use outbox_sdk::inbox::{
    DedupDecision, DeliveryContext, Inbox, InboxExceptionRecord, QuarantineReason,
};
use outbox_sdk::protocol::EventEnvelope;
use sea_orm::{
    ConnectOptions, ConnectionTrait, Database, DatabaseConnection, DbBackend, Statement,
    TransactionTrait,
};
use uuid::Uuid;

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
        "CREATE TABLE inbox_event (
            consumer text NOT NULL,
            event_id uuid NOT NULL,
            envelope bytea NOT NULL,
            content_hash bytea NOT NULL,
            status text NOT NULL CHECK (status IN ('processed','retryable','rejected','parked')),
            stream text NOT NULL,
            topic text NOT NULL,
            partition_id integer NOT NULL CHECK (partition_id >= 0),
            source_offset bigint NOT NULL CHECK (source_offset >= 0),
            detail text,
            observation_version bigint NOT NULL DEFAULT 1,
            reported_observation_version bigint NOT NULL DEFAULT 0,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (consumer, event_id),
            CHECK (reported_observation_version <= observation_version)
        )",
    )
    .await
    .unwrap();
    pool.execute_unprepared(
        "CREATE TABLE inbox_exception (
            exception_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            consumer text NOT NULL,
            event_id uuid,
            envelope bytea NOT NULL,
            content_hash bytea NOT NULL,
            stream text NOT NULL,
            topic text NOT NULL,
            partition_id integer NOT NULL,
            source_offset bigint NOT NULL,
            reason text NOT NULL,
            status text NOT NULL DEFAULT 'isolated' CHECK (status IN ('isolated','resolved')),
            created_at timestamptz NOT NULL DEFAULT now(),
            resolved_at timestamptz,
            UNIQUE (consumer, stream, topic, partition_id, source_offset, reason)
        )",
    )
    .await
    .unwrap();

    (pool, admin, schema)
}

async fn count(pool: &DatabaseConnection, table: &str) -> i64 {
    let statement = match table {
        "inbox_event" => "SELECT count(*) AS count FROM inbox_event",
        "inbox_exception" => "SELECT count(*) AS count FROM inbox_exception",
        _ => panic!("test count table is not allowlisted"),
    };
    pool.query_one_raw(Statement::from_string(DbBackend::Postgres, statement))
        .await
        .unwrap()
        .unwrap()
        .try_get::<i64>("", "count")
        .unwrap()
}

#[tokio::test]
#[ignore = "requires OUTBOX_TEST_POSTGRES_URL for a disposable database"]
async fn inbox_dedup_and_exception() {
    let (pool, admin, schema) = isolated_pool().await;
    let inbox = Inbox::new("generation-service");
    let routed =
        EventEnvelope::from_bytes(include_bytes!("../fixtures/v1/valid/routed.json")).unwrap();
    let delivery = DeliveryContext {
        stream: "llm-gateway".to_owned(),
        topic: "call.succeeded.generation".to_owned(),
        partition_id: 0,
        source_offset: 40,
    };

    let tx = pool.begin().await.unwrap();
    assert_eq!(
        inbox.register(&tx, &delivery, &routed).await.unwrap(),
        DedupDecision::New
    );
    tx.commit().await.unwrap();
    assert_eq!(count(&pool, "inbox_event").await, 1);

    // Identical redelivery is a duplicate; different content is a conflict, and neither
    // overwrites the processed identity.
    let tx = pool.begin().await.unwrap();
    assert_eq!(
        inbox.register(&tx, &delivery, &routed).await.unwrap(),
        DedupDecision::Duplicate
    );
    tx.rollback().await.unwrap();

    let changed = EventEnvelope::from_bytes(
        String::from_utf8(routed.original_bytes().to_vec())
            .unwrap()
            .replace("\"attempt\": 1", "\"attempt\": 2")
            .as_bytes(),
    )
    .unwrap();
    let tx = pool.begin().await.unwrap();
    assert_eq!(
        inbox.register(&tx, &delivery, &changed).await.unwrap(),
        DedupDecision::Conflict
    );
    tx.rollback().await.unwrap();

    // Exception isolation is idempotent by position + reason and keeps a corrupt (no-ID) entry
    // alongside a valid one.
    let tx = pool.begin().await.unwrap();
    inbox
        .quarantine(
            &tx,
            &InboxExceptionRecord {
                consumer: "generation-service".to_owned(),
                event_id: Some(routed.event_id()),
                envelope: routed.original_bytes().to_vec(),
                stream: "llm-gateway".to_owned(),
                topic: "call.succeeded.generation".to_owned(),
                partition_id: 0,
                source_offset: 41,
                reason: QuarantineReason::Permanent,
                detail: Some("rejected".to_owned()),
            },
        )
        .await
        .unwrap();
    inbox
        .quarantine(
            &tx,
            &InboxExceptionRecord {
                consumer: "generation-service".to_owned(),
                event_id: None,
                envelope: b"not a valid envelope".to_vec(),
                stream: "llm-gateway".to_owned(),
                topic: "call.succeeded.generation".to_owned(),
                partition_id: 0,
                source_offset: 42,
                reason: QuarantineReason::CorruptEnvelope,
                detail: None,
            },
        )
        .await
        .unwrap();
    // Repeating the same position and reason is a no-op.
    inbox
        .quarantine(
            &tx,
            &InboxExceptionRecord {
                consumer: "generation-service".to_owned(),
                event_id: Some(routed.event_id()),
                envelope: routed.original_bytes().to_vec(),
                stream: "llm-gateway".to_owned(),
                topic: "call.succeeded.generation".to_owned(),
                partition_id: 0,
                source_offset: 41,
                reason: QuarantineReason::Permanent,
                detail: Some("rejected".to_owned()),
            },
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(count(&pool, "inbox_exception").await, 2);

    pool.close().await.unwrap();
    admin
        .execute_unprepared(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
        .await
        .unwrap();
    admin.close().await.unwrap();
}
