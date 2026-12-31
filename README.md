# outbox-sdk (Rust)

Rust SDK for the PostgreSQL transactional outbox producer and Iggy consumer.
It writes immutable v1 event envelopes inside the host's SeaORM transaction and,
on the consume side, runs Inbox deduplication, the host handler and derived
events in one transaction before manually committing the exact Iggy position.

This is a **library**, not a deployable service: there is no executable, config
loader, runtime config file or implicit global state. The host injects the
database, transaction provider, handler, broker source and policy explicitly.

- Crate: `outbox-sdk` (library name `outbox_sdk`)
- Version: `0.1.0`
- Repository: <https://github.com/hellobenben/outbox-sdk-rust>
- License: Apache-2.0 (see `Cargo.toml`)
- MSRV: Rust 1.95, edition 2024
- **Not published to crates.io yet** — depend on it from GitHub.
- Shares the v1 event envelope and PostgreSQL contract with
  [outbox-sdk-go](https://github.com/hellobenben/outbox-sdk-go).

## Features and modules

| Feature | Default | Enables | Modules |
| --- | --- | --- | --- |
| `postgres` | yes | `sea-orm` 2.0.4 | `postgres`, `inbox`, `consumer` |
| `iggy` | yes | `iggy` 0.12.1-edge.1, `futures-util` | `iggy` (`IggySource`) |

`protocol`, `routing` and `source` always compile, even with
`--no-default-features`. `Consumer` requires the `postgres` feature; the
`IggySource` adapter requires the `iggy` feature. Use the default features for a
full producer + Iggy consumer, or trim them explicitly:

```toml
outbox-sdk = { git = "https://github.com/hellobenben/outbox-sdk-rust", branch = "main", default-features = false, features = ["postgres"] }
# or broker-only:
outbox-sdk = { git = "https://github.com/hellobenben/outbox-sdk-rust", branch = "main", default-features = false, features = ["iggy"] }
```

## Installation

Until a crates.io release exists, add the GitHub dependency:

```toml
[dependencies]
outbox-sdk = { git = "https://github.com/hellobenben/outbox-sdk-rust", branch = "main" }
```

For reproducible builds pin a commit with `rev = "<commit-sha>"` (or a future
tag) and commit `Cargo.lock`. The host will typically also need the crates used
in the examples below:

```toml
async-trait = "0.1"
chrono = "0.4"
sea-orm = { version = "2.0.4", features = ["sqlx-postgres", "runtime-tokio-native-tls"] }
serde_json = "1"
tokio = { version = "1", features = ["macros", "rt-multi-thread", "signal", "time"] }
uuid = { version = "1", features = ["v7"] }
```

Use SeaORM `2.0.4` (the exact version the SDK pins) so the `DatabaseTransaction`
passed to `TransactionProvider`/`Handler` has the same type. Do not put real
credentials in `Cargo.toml`, source code or committed configuration; load
connection strings from the host environment/secret store.

```sh
cargo add --git https://github.com/hellobenben/outbox-sdk-rust --branch main outbox-sdk
```

## 1. Prepare PostgreSQL

The SDK uses **unqualified table names** and never hardcodes a schema. The host
sets the target schema through SeaORM's `search_path` and creates the tables
with its own versioned migration (`YYYY-MM-DD_NNN_name.sql`). The full DDL
contract is in [docs/POSTGRESQL.md](docs/POSTGRESQL.md); the SDK requires these
three tables (`outbox_sdk::postgres::REQUIRED_TABLES`):

| Table | Written by | Purpose |
| --- | --- | --- |
| `outbox_event` | `OutboxWriter::write` / `write_batch` | Pending events. Identity, raw bytes, routing and optional source columns are written by the SDK; Relay owns status/lease/observation columns. |
| `inbox_event` | `Inbox::register` (inside `Consumer::process`) | Dedup keyed by `(consumer, event_id)`. |
| `inbox_exception` | `Inbox::quarantine` (via `Consumer`) | Isolated deliveries keyed by `(consumer, stream, topic, partition_id, source_offset, reason)`. |

`outbox_retry_audit` is documented in [docs/POSTGRESQL.md](docs/POSTGRESQL.md)
for the Relay/operations side; this SDK does not write it. The SDK does not
create or alter tables and does not use AutoMigrate.

Setting the schema on the host connection:

```rust
use sea_orm::{ConnectOptions, Database, DatabaseConnection};

let mut options = ConnectOptions::new(db_url); // e.g. postgres://user:password@host:5432/app
options.set_schema_search_path("app");
let db: DatabaseConnection = Database::connect(options).await?;
```

Grant least-privilege permissions in the host deployment: the producer needs
`INSERT`/`SELECT` on `outbox_event`; the consumer needs the `inbox_event` /
`inbox_exception` tables; the Relay (a separate process, outside this SDK)
needs `outbox_event` status/lease updates. Connection credentials belong to the
host environment, never to committed files or code.

## 2. Event envelope protocol

`outbox_sdk::protocol` implements the immutable v1 envelope. The JSON schema is
[`schemas/v1/event-envelope.schema.json`](schemas/v1/event-envelope.schema.json)
and valid/invalid fixtures live in `fixtures/v1/`.

- `EventEnvelope::new(Uuid::now_v7(), EventDraft { ... })` validates and freezes
  a new event. `event_id` must be UUIDv7.
- `occurred_at` is serialized as UTC RFC3339 with a `Z` suffix
  (`DateTime<Utc>` handles this).
- `payload` must be a JSON object (`serde_json::json!({ ... })`).
- Optional fields: `route`, `trace_id`, `causation_id`, `subject_version`.
- `EventEnvelope::from_bytes(&bytes)` decodes and validates without normalizing
  the input; unknown fields, malformed JSON and invalid fields return
  `ProtocolError`. The exact received bytes are retained:
  - `event.original_bytes()` — immutable wire bytes to store/re-publish;
  - `event.fingerprint()` — SHA-256 of the original bytes;
  - accessors such as `event.event_id()`, `event.subject_id()`,
    `event.correlation_id()`, `event.route()`.
- Reuse the same `event_id` and the **exact same bytes** when retrying; the same
  ID with different content is a conflict, never an overwrite.

```rust
use chrono::Utc;
use outbox_sdk::protocol::{EventDraft, EventEnvelope};
use serde_json::json;
use uuid::Uuid;

let event = EventEnvelope::new(
    Uuid::now_v7(),
    EventDraft {
        event_type: "order.created".to_owned(),
        source: "order-service".to_owned(),
        subject_id: "order-123".to_owned(),
        correlation_id: "order-123".to_owned(),
        event_version: 1,
        occurred_at: Utc::now(),
        payload: json!({ "order_id": "order-123", "status": "created" }),
        route: None,
        trace_id: None,
        causation_id: None,
        subject_version: None,
    },
)?;
```

Derived events reuse the parent's `correlation_id`, set `causation_id` to the
parent `event_id`, and inherit `trace_id` unless the draft overrides it:

```rust
use outbox_sdk::protocol::DerivedDraft;

let child = event.derive_event(
    Uuid::now_v7(),
    DerivedDraft {
        event_type: "invoice.issued".to_owned(),
        source: "billing-service".to_owned(),
        subject_id: event.subject_id().to_owned(),
        event_version: 1,
        occurred_at: Utc::now(),
        payload: json!({ "issued": true }),
        route: None,
        trace_id: None, // None inherits the parent's trace_id
        subject_version: None,
    },
)?;
```

## 3. Static topology and routing

`StaticTopology` is an immutable deployment manifest of exact
`(source, event_type, route, version)` bindings. It does not normalize or fall
back. Mapping: `stream = source`, `topic = event_type` or
`event_type.route` (dot-joined), `partition_key = subject_id`.

```rust
use outbox_sdk::routing::{OrderingRule, RouteBinding, StaticTopology};

let topology = StaticTopology::new(vec![
    RouteBinding::new(
        "order-service",
        "order.created",
        None,
        [1],
        OrderingRule::Incremental,
    ),
    RouteBinding::new(
        "billing-service",
        "invoice.issued",
        None,
        [1],
        OrderingRule::Incremental,
    ),
    RouteBinding::new(
        "order-service",
        "order.status",
        Some("snapshot"),
        [1, 2],
        OrderingRule::Snapshot,
    ),
])?;
```

- Versions must be non-empty and > 0; duplicate bindings and two bindings
  mapping to the same `(stream, topic)` are rejected (`TopologyCollision` /
  `DuplicateBinding` / `InvalidName`).
- `OrderingRule::Incremental`: every event is an independent fact handled once
  per event ID.
- `OrderingRule::Snapshot`: authorization requires `subject_version` on the
  event; a missing value returns `RoutingError::MissingSubjectVersion`. The
  consumer still deduplicates by event ID and hands authorized events to the
  `Handler`; the handler decides from `event.subject_version()` whether a
  snapshot is stale.
- `topology.authorize(&event)` returns the destination and ordering, or
  `Unauthorized` / `UnsupportedVersion`.

The Relay (out of scope for this library) publishes `event.original_bytes()` as
the Iggy message payload to the mapped stream/topic. The consumer receives those
exact bytes.

## 4. Producer: `OutboxWriter` inside the host transaction

`OutboxWriter::new(topology)` validates/routes each event and inserts into
`outbox_event` through the connection/transaction you pass. It **never** begins,
commits or rolls back the host transaction and never performs remote I/O inside
it.

```rust
use outbox_sdk::postgres::{OutboxWriter, PostgresError};
use sea_orm::{DatabaseConnection, TransactionTrait};

async fn create_order(
    db: &DatabaseConnection,
    writer: &OutboxWriter,
    event: &outbox_sdk::protocol::EventEnvelope,
) -> Result<(), Box<dyn std::error::Error>> {
    let tx = db.begin().await?;
    // ... host business writes through &tx ...

    // Outbox write in the same transaction.
    match writer.write(&tx, event).await {
        Ok(()) => {}
        Err(PostgresError::Conflict(id)) => {
            // Same event ID, different bytes: roll back and abort the host tx.
            tx.rollback().await?;
            return Err(format!("outbox conflict for event {id}").into());
        }
        Err(error) => return Err(error.into()),
    }

    tx.commit().await?;
    Ok(())
}
```

`write_batch(&tx, &events)` behaves the same for a finite batch:

- Events are deduplicated by `event_id` and authorized before any SQL is issued.
  Byte-identical duplicates within a batch collapse; same ID with different
  bytes fails the whole batch with `PostgresError::Conflict` before writing rows
  (leaving no partial rows in the host transaction).
- After `INSERT ... ON CONFLICT (event_id) DO NOTHING`, existing rows are
  re-read and compared. Identical content is idempotent; different content
  returns `PostgresError::Conflict` and the host is expected to roll back.
- Other errors: `PostgresError::Routing(RoutingError)` for unauthorized/invalid
  topology mappings, `PostgresError::Database(&'static str)` for PostgreSQL
  failures (driver details are intentionally hidden).
- Identity, raw bytes, routing and optional source columns are written: `event_id`, `envelope`,
  `content_hash`, `event_type`, `source`, `subject_id`, `correlation_id`,
  `route`, `event_version`, `occurred_at`, `stream`, `topic`, `traceparent`, `tracestate`. Relay status/lease
  columns stay at database defaults.

Publishing to Iggy/Relay workers is a separate deployable process and is not
part of this library.

## 5. Consumer: Inbox dedup, host handler, manual Iggy commits

### 5.1 Transaction and offset rules

For every delivery from `Source`:

1. `Consumer::process` registers the event in `inbox_event` with key
   `(consumer_group, event_id)`:
   - new event → run the `Handler` and persist its returned derived events via
     `OutboxWriter::write_batch`, all in the same `DatabaseTransaction`;
   - duplicate with identical bytes → return `ProcessOutcome::Duplicate` without
     calling the handler;
   - same ID with different content → return `ProcessOutcome::Conflict`.
2. On success the transaction commits; only **after** that commit does
   `Consumer::run` call `source.commit(record.position)` with the exact polled
   position.
3. On any failure the transaction is rolled back (drop/rollback), so Inbox,
   business writes and derived events never partially commit. A redelivery is
   then either processed or deduplicated by Inbox.

### 5.2 Handler

```rust
#[async_trait::async_trait]
pub trait Handler: Send + Sync {
    async fn handle(
        &self,
        transaction: &sea_orm::DatabaseTransaction,
        event: &outbox_sdk::protocol::EventEnvelope,
    ) -> Result<Vec<outbox_sdk::protocol::EventEnvelope>, HandlerError>;
}
```

- Use only `transaction` for business writes and derived outbox events. Do not
  commit/rollback it and do not perform remote I/O inside it.
- Return `Ok(derived_events)`; the consumer persists them in the same
  transaction (`[]` means no derived events).
- Return `HandlerError::Retryable(reason)` for temporary failures (rollback,
  `source.rewind()`, backoff, retry within budget).
- Return `HandlerError::Permanent(reason)` to roll back and quarantine
  immediately.

### 5.3 TransactionProvider

```rust
#[async_trait::async_trait]
pub trait TransactionProvider: Send + Sync {
    async fn begin(&self) -> Result<sea_orm::DatabaseTransaction, ConsumerError>;
}
```

The consumer begins and ends only its own transactions through this provider.
Map `begin` failures to `ConsumerError::Begin`; `commit`/`rollback` failures are
reported as `ConsumerError::End`.

### 5.4 Source and built-in Iggy adapter

```rust
#[async_trait::async_trait]
pub trait Source: Send {
    type Position: Clone + Send + Sync + 'static;
    fn stream(&self) -> &str;
    fn topic(&self) -> &str;
    async fn poll(&mut self) -> Result<Option<Record<Self::Position>>, SourceError>;
    async fn commit(&mut self, position: Self::Position) -> Result<(), SourceError>;
    async fn rewind(&mut self) -> Result<(), SourceError>;
}
```

- `Record { partition_id, offset, payload, position }`: `payload` is the exact
  Iggy message bytes; `position` is adapter-specific durable position data
  (for Iggy, a `Checkpoint`) passed back unchanged to `commit`.
- `poll` returns `Ok(None)` when no message is available; the consumer waits
  `RetryPolicy::backoff` before polling again.
- `commit` must durably persist the position; the consumer only calls it after
  the transaction (or quarantine transaction) has committed.
- `rewind` resets the partition so uncommitted/prefetched records are
  redelivered after a failure.
- `SourceError` variants: `Read`, `Commit`, `Rewind`, `Close`.

**Built-in Iggy adapter (feature `iggy`)**:

```rust
use outbox_sdk::iggy::{IggySource, IggySourceConfig};

let mut source = IggySource::connect(IggySourceConfig {
    connection: iggy_url, // e.g. "iggy://user:password@127.0.0.1:8290"
    stream: "order-service".to_owned(),
    topic: "order.created".to_owned(),
    group: "billing-service".to_owned(),
    poll_wait: std::time::Duration::from_millis(500),
    connect_timeout: std::time::Duration::from_secs(5),
})
.await?;

// ... run the consumer loop, then always shut the source down gracefully:
source.shutdown().await?;
```

- No defaults are applied implicitly: every `IggySourceConfig` field is required.
- The stream and topic must already exist on the broker (provision them in the
  host/deployment; the live test creates them with an Iggy producer before
  connecting). `connect` joins the named consumer group with manual commit
  polling.
- The connection string shown above is a placeholder; never commit real Iggy
  credentials.
- `IggySource::shutdown()` leaves the consumer group and flushes stored offsets
  so another member can take over without waiting for session expiry. **Call
  `shutdown()` before dropping the source**; dropping alone does not guarantee a
  graceful leave.

### 5.5 Consumer policy and full loop

```rust
use outbox_sdk::consumer::{Consumer, RetryPolicy};

let consumer = Consumer::new(
    "billing-service", // consumer group / inbox consumer name
    topology.clone(),
    RetryPolicy {
        max_attempts: 3,
        backoff: std::time::Duration::from_secs(2),
        quarantine_continue: false,
    },
);
```

| Policy field | Meaning |
| --- | --- |
| `max_attempts` | After a retryable handler failure, retry at most this many additional times (each retry rolls back, `rewind`s and sleeps `backoff`). If still failing, quarantine with reason `retry_exhausted`. |
| `backoff` | Delay between retries and after an empty poll (`Ok(None)`). |
| `quarantine_continue` | `true`: after committing a quarantine row, commit the offset and continue. `false`: do not commit the offset; the partition blocks at the failure for strong ordering. |

What gets quarantined (`inbox_exception`): corrupt/unparseable envelope
(`corrupt_envelope`), unauthorized source/type/route/version (`unauthorized`),
same event ID with different bytes (`conflict`), handler permanent rejection
(`permanent`), and exhausted retries (`retry_exhausted`). Quarantine rows are
written in their own transaction and are idempotent by
`(consumer, stream, topic, partition_id, source_offset, reason)`.

`Consumer::run` runs one sequential consumption loop for the supplied `Source`
handle. It returns `Err(ConsumerError)` on a fatal source/inbox/transaction
failure; otherwise it runs until cancelled. Dropping the returned future is safe cancellation:
uncommitted transactions roll back and redelivered events are deduplicated by
Inbox. For parallel partition consumption, run multiple consumer instances
(one `Source`/`run` per task) in the same Iggy consumer group; the broker
distributes partitions.

Complete handler + provider + run example:

```rust
use async_trait::async_trait;
use chrono::Utc;
use outbox_sdk::consumer::{
    Consumer, ConsumerError, Handler, HandlerError, RetryPolicy, TransactionProvider,
};
use outbox_sdk::iggy::{IggySource, IggySourceConfig};
use outbox_sdk::protocol::{DerivedDraft, EventEnvelope};
use outbox_sdk::routing::{OrderingRule, RouteBinding, StaticTopology};
use sea_orm::{
    ConnectionTrait, DatabaseConnection, DatabaseTransaction, Statement, TransactionTrait, Value,
};
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

struct BillingHandler;

#[async_trait]
impl Handler for BillingHandler {
    async fn handle(
        &self,
        transaction: &DatabaseTransaction,
        event: &EventEnvelope,
    ) -> Result<Vec<EventEnvelope>, HandlerError> {
        // 1. Business write through the supplied transaction (placeholder table/SQL).
        transaction
            .execute_raw(Statement::from_sql_and_values(
                transaction.get_database_backend(),
                "UPDATE billing_order SET status = $1 WHERE order_id = $2",
                [
                    Value::from("issued"),
                    Value::from(event.subject_id().to_owned()),
                ],
            ))
            .await
            .map_err(|_| HandlerError::Retryable("business update failed".to_owned()))?;

        // 2. Derived event; CorrelationID/causation are filled by derive_event.
        let derived = event
            .derive_event(
                Uuid::now_v7(),
                DerivedDraft {
                    event_type: "invoice.issued".to_owned(),
                    source: "billing-service".to_owned(),
                    subject_id: event.subject_id().to_owned(),
                    event_version: 1,
                    occurred_at: Utc::now(),
                    payload: json!({ "issued": true }),
                    route: None,
                    trace_id: None,
                    subject_version: None,
                },
            )
            .map_err(|_| HandlerError::Permanent("invalid derived event".to_owned()))?;

        // The consumer persists these via OutboxWriter in this same transaction.
        Ok(vec![derived])
    }
}

struct SeaOrmTransactions {
    db: DatabaseConnection,
}

#[async_trait]
impl TransactionProvider for SeaOrmTransactions {
    async fn begin(&self) -> Result<DatabaseTransaction, ConsumerError> {
        self.db.begin().await.map_err(|_| ConsumerError::Begin)
    }
}

async fn run_consumer(
    db: DatabaseConnection,
    iggy_url: String,
) -> Result<(), Box<dyn std::error::Error>> {
    let topology = StaticTopology::new(vec![
        RouteBinding::new(
            "order-service",
            "order.created",
            None,
            [1],
            OrderingRule::Incremental,
        ),
        RouteBinding::new(
            "billing-service",
            "invoice.issued",
            None,
            [1],
            OrderingRule::Incremental,
        ),
    ])?;
    let consumer = Consumer::new(
        "billing-service",
        topology,
        RetryPolicy {
            max_attempts: 3,
            backoff: Duration::from_secs(2),
            quarantine_continue: false,
        },
    );
    let handler = BillingHandler;
    let provider = SeaOrmTransactions { db };

    let mut source = IggySource::connect(IggySourceConfig {
        connection: iggy_url,
        stream: "order-service".to_owned(),
        topic: "order.created".to_owned(),
        group: "billing-service".to_owned(),
        poll_wait: Duration::from_millis(500),
        connect_timeout: Duration::from_secs(5),
    })
    .await?;

    // Replace host_cancel() with the host's own shutdown signal.
    let result = tokio::select! {
        result = consumer.run(&mut source, &handler, &provider) => result,
        _ = host_cancel() => Ok(()),
    };

    // Always leave the consumer group gracefully before dropping the source.
    if let Err(error) = source.shutdown().await {
        eprintln!("iggy shutdown failed: {error}");
    }
    result?;
    Ok(())
}

async fn host_cancel() {
    // For example, await the host's cancellation token or OS signal.
    tokio::signal::ctrl_c().await.ok();
}
```

Notes:

- `Handler` and `TransactionProvider` use `#[async_trait]`; the host needs the
  `async-trait` crate.
- Derived events returned from `handle` are persisted by the consumer via an
  internal `OutboxWriter` in the same transaction; the handler does not need its
  own writer unless it writes extra outbox events directly.
- The handler is only called for `DedupDecision::New`; duplicate deliveries are
  committed without re-running it.
- Recovery/repair/replay for quarantined `inbox_exception` rows is a host
  operations workflow in this SDK: the SDK writes the exception rows and dedup
  contract; it does not include a repair/replay command or offset-reset API.

## 6. Errors reference

| Type / variant | Meaning |
| --- | --- |
| `protocol::ProtocolError` | `MalformedJson`, `MissingField`, `InvalidField`, `UnknownField`. |
| `routing::RoutingError` | `Unauthorized`, `UnsupportedVersion`, `MissingSubjectVersion`, `TopicCollision`, `DuplicateBinding`, `InvalidName`. |
| `postgres::PostgresError` | `Routing(RoutingError)`, `Conflict(Uuid)`, `Database(&'static str)`. |
| `consumer::HandlerError` | `Retryable(String)` or `Permanent(String)`. |
| `consumer::ConsumerError` | `Source(SourceError)`, `Inbox(InboxError)`, `Begin`, `End`. |
| `source::SourceError` | `Read`, `Commit`, `Rewind`, `Close`. |
| `inbox::InboxError` | `Database` (driver details hidden). |

`Consumer::process(transaction, delivery, event, handler)` is public for hosts
that want to drive one transaction themselves; it runs Inbox registration, the
handler and derived-event persistence against the supplied transaction and
returns `ProcessOutcome::{Handled, Duplicate, Conflict}` or a `HandlerError`.

## 7. Verification

From the repository root:

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo build --locked
cargo test --locked
cargo check --no-default-features
cargo check --no-default-features --features postgres
cargo check --no-default-features --features iggy
```

Default tests use mock/unit databases and need no external service. Live
PostgreSQL and Iggy tests are `#[ignore]` and use disposable/isolated resources;
never point them at shared or production data:

```sh
OUTBOX_TEST_POSTGRES_URL="postgres://user:password@127.0.0.1:5432/outbox_sdk_test" \
  cargo test --locked -- --ignored

OUTBOX_TEST_IGGY_URL="iggy://user:password@127.0.0.1:8290" \
  cargo test --no-default-features --features iggy --test iggy_live -- --ignored
```

The URLs above are placeholders. The Iggy live test creates a uniquely named
stream, verifies that committed offsets resume after `shutdown()` and a
reconnect, then deletes that stream. See [docs/PROJECT_ARCHITECTURE.md](docs/PROJECT_ARCHITECTURE.md)
and [docs/TDD.md](docs/TDD.md) for details and test evidence.

## Related documents

- [docs/POSTGRESQL.md](docs/POSTGRESQL.md) — SQL table contract (DDL, columns, constraints).
- [docs/PROJECT_ARCHITECTURE.md](docs/PROJECT_ARCHITECTURE.md) — module layout, feature boundaries and verification notes.
- [docs/TDD.md](docs/TDD.md) — red/green/refactor development records.
- [schemas/v1/event-envelope.schema.json](schemas/v1/event-envelope.schema.json) — vendored v1 envelope JSON Schema.

## Consumer propagation

Custom Source implementations must populate Record.provenance with the validated carrier or None. IggySource reads the original header entries before map conversion and retains the original checkpoint. Missing, duplicated, malformed and oversized fields do not reject a message.

Use Consumer::with_scope with a host DeliveryScope. Its wrap method instruments the supplied future per delivery, including retries and the original commit. Poll the supplied future to completion and return its result. Implement current to inject the active handler context for derived events. Keep the scope local to the future and never hold thread-local guards across await. Direct process callers own the scope and transaction. Envelope bytes, deduplication and offsets are unchanged.
