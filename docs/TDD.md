# TDD execution record

## Baseline

- Repository: new orphan branch `feature/refactor-outbox-postgres-iggy`.
- Code baseline: none. The worktree contained only `.git`; there were no sources, tests, manifests, releases, callers, or prior test/build results to preserve.
- Standards: Rust v2.0.1 `428e3e152d30a097f80210aba0eb71385bc2b48f`, verified by exact tag and `git rev-parse HEAD` in the shared read-only checkout.
- Scope: a library, not a deployable service. No executable, configuration loader, deployment manifest, implicit global configuration, or empty service layers.

## Protocol rejection: missing event_id

- Red test: `tests/protocol.rs::rejects_an_envelope_without_event_id` expects `ProtocolError::MissingField("event_id")` for an otherwise valid envelope without `event_id`.
- Red command: `cargo test --no-default-features --test protocol rejects_an_envelope_without_event_id -- --exact`.
- Red result: failed as expected with exit code 101 and `E0432: unresolved import outbox_sdk::protocol`; the protocol API did not exist. Earlier dependency-resolution attempts also failed on SQLx feature names and exact versions required by Iggy; those manifest-only errors were corrected before this valid red run.
- Green: implemented only JSON object decoding and the required `event_id` check with typed errors and retained input bytes; reran the same command.
- Refactor: none beyond keeping the implementation in a dedicated protocol module; same targeted test rerun.

## Protocol v1 schema, fixtures, creation, derivation, and immutability

- Red: expanded `cargo test --no-default-features --test protocol` failed with exit 101 (`DerivedDraft`/`EventDraft`, getters, fingerprint, constructor, and typed invalid-field errors absent). Five tests covered vendored valid/invalid fixtures, schema agreement, exact bytes, UUIDv7, UTC time, and direct-upstream derivation.
- Green: first implementation run passed 4/5 and identified that the schema treated `format: uuid` as an annotation for `bad-causation.json`; the targeted assertion remained red with `schema accepted ... causation_id: upstream`. Added an explicit UUID pattern and reran all five: 5 passed, 0 failed.
- Refactor: grouped field extraction into explicit helpers and made `Debug` omit payload and original bytes; protocol suite rerun remained green.

## Exact static routing and authorization

- Red: `cargo test --no-default-features --test routing` failed with exit 101 (`E0432: unresolved import outbox_sdk::routing`). Four tests covered exact stream/topic/partition mapping, source/route/version rejection, collision/duplicate rejection, malformed names, and snapshot version requirements.
- Green: implemented immutable `StaticTopology`; initial compile identified an ambiguous `Option<impl Into<String>>` for `None`, so the public constructor was refined to `Option<&str>`. Rerun: 4 passed, 0 failed.
- Refactor: centralized dotted-name and topic construction; no behavior change, routing suite green.

## PostgreSQL producer transaction contract

- Red test: `tests/postgres.rs::transaction_lifecycle_batch_conflicts_and_cancellation`, using `OUTBOX_TEST_POSTGRES_URL` only when the ignored live test is explicitly selected. Covers same-content reuse, same-ID/different-content conflict, batch commit, host rollback, deferred commit failure, blocked async write cancellation, independent counts, and exact original bytes.
- Red command: `cargo test --no-default-features --features postgres --test postgres --no-run`.
- Red result: initial port failed to compile against the SQLx-shaped API; the tech stack was then corrected to SeaORM (see below).
- Green: `OutboxWriter` reimplemented over SeaORM `ConnectionTrait` (`write`/`write_batch`), using a set-based read to classify conflicts before any insert and `INSERT ... ON CONFLICT (event_id) DO NOTHING` with a byte-identity re-read. `cargo check --no-default-features --features postgres` passes; the live test compiles and is ignored unless `OUTBOX_TEST_POSTGRES_URL` is set.
- Refactor: single-batch path shared by `write` and `write_batch`; no savepoints, no `DbErr` leak, no transaction lifecycle ownership.

## SeaORM migration (tech-stack correction)

- Correction: workspace uses SeaORM, not SQLx. The SQLx producer/consumer/inbox were reimplemented over `sea_orm::ConnectionTrait` / `DatabaseTransaction` / `TryInsertResult`; `sea-orm =2.0.4` (features `sqlx-postgres`, `macros`, `with-uuid`, `with-chrono`) replaced the sqlx dependency, and the `mock`/`runtime-tokio-native-tls` features moved to dev-dependencies so the library build carries no connection runtime (the `aws-lc-sys` C toolchain still arrives through the `iggy` feature's `rustls`, noted below).
- Red: `cargo test --no-default-features --features postgres` failed to compile (exit 101) with the sea-orm 2.0.4 API mismatches: `try_get` now takes `(prefix, column)`, raw statements require `query_one_raw`, `TransactionTrait` must be in scope for `begin`, and the composite inbox primary key's `RETURNING` row must supply every key column.
- Green: fixed the test call sites and the mock row; reran `cargo test --locked --no-default-features --features postgres` — 14 passed, 0 failed, 2 ignored.

## Consumer loop and transactional Inbox (MockDatabase)

- Red test: `tests/consumer.rs`, five tests driving `Consumer::run` with a fake `Source`, a recording `Handler`, and a `MockDatabase` transaction provider: one handler run + offset commit; duplicate redelivery skips the handler; unauthorized events never reach the handler; permanent failure quarantines without committing; retryable failure rewinds then quarantines after the budget.
- Red result: the first run failed because the inbox `RETURNING` row for the composite key `(consumer_group, event_id)` was missing `consumer_group`, so `register` could not decode the inserted key and returned a database error instead of `New`.
- Green: supplied both primary-key columns in the mock row; all five consumer tests pass (`cargo test --locked --no-default-features --features postgres`).
- Refactor: `process` (inbox dedup + handler + derived-event write in one host transaction) is public so hosts can drive it directly; `run` only wraps polling, retry/rewind, quarantine, and offset commit after commit.

## Public API and host-injected dependencies (6.1/6.4)

- Verification: `cargo test --locked --no-default-features --features postgres` exercises the public entry points — `OutboxWriter`, `Inbox`, `Consumer`, `StaticTopology`, `EventEnvelope` — with host-injected transaction/handler/source, confirming no executable, config loader, or implicit global state.
- `cargo check --no-default-features` (core `protocol`/`routing`) passes; `cargo check --no-default-features --features postgres` passes; `cargo fmt --check` passes after `cargo fmt`.

## Iggy `Source` adapter (4.1/4.3, feature iggy)

- Compilation: `src/iggy.rs` implements `Source<Position = Checkpoint>` using the pinned Iggy client (`iggy =0.12.1-edge.1`, matching the workspace reference), manual-commit polling, `Checkpoint` offset commit, and `seek` rewind.
- Build environment correction: the host has MSVC Build Tools (`cl.exe` 14.51) and the bundled CMake; `aws-lc-sys` 0.48 ships prebuilt nasm objects enabled by `AWS_LC_SYS_PREBUILT_NASM=1` (no system nasm/gcc needed). Host `~/.cargo/config.toml` sets `build.rustc-wrapper = "sccache"`, whose server was version-incompatible during this session, so verification runs set `RUSTC_WRAPPER=` and `-j 1`.
- Dependency fix: `Cargo.lock` resolved `iggy_common`/`iggy_binary_protocol` to `0.12.1-edge.9` while `iggy` was pinned at `0.12.1-edge.1` (41 compile errors in `client_wrapper.rs`); pinned both to `0.12.1-edge.1` with `cargo update --precise 0.12.1-edge.1`, matching the workspace reference.
- Feature-gating fix: `Source`/`Record`/`SourceError` moved to `src/source.rs` (re-exported from `consumer`) so `--no-default-features --features iggy` compiles without SeaORM/`postgres`; both API drifts (`PollOptions::wait(IggyDuration)`, `message.message.payload`) corrected.
- Red: `tests/iggy_live.rs::iggy_source_commits_and_resumes_from_durable_offset` connects to the local `iggy` broker (`OUTBOX_TEST_IGGY_URL` or `iggy://iggy:iggy@127.0.0.1:8290`), creates a unique `outbox-verify-<uuid>` stream, consumes `first`, commits, reconnects as a fresh group member and expects `second`. First run failed with `timed out waiting for an Iggy record` after the first member was dropped without leaving the group (it stayed attached, so the new member was not assigned the partition).
- Green: added `IggySource::shutdown()` (`IggyConsumer::shutdown`, leaving the group and flushing offsets; `SourceError::Close`), called before reconnecting in the test. Rerun: 1 passed, 0 failed (0.28s); the test deletes its stream afterward.
- Verification: `cargo fmt --check`, `cargo clippy --locked --all-targets --all-features -- -D warnings`, `cargo build --locked`, `cargo test --locked` (all suites), and `cargo check --locked` for `--no-default-features`, `--features postgres`, `--features iggy` all pass.
- Not covered: hard-interrupt recovery and the Go client live round-trip in task 2.1, and the Relay send-ack path (outside this library).

## 逐事件来源

tests/postgres.rs 最初缺少 Source 和 OutboxWriter::with_sources，编译失败。附加不可变宿主来源后通过编译，但原表首次写入失败。新迁移后，使用一次性 PostgreSQL 和 OUTBOX_TEST_POSTGRES_URL 运行 cargo test --locked --offline --no-default-features --features postgres --test postgres -- --ignored 通过。验证混批、相同 ID 重放、冲突、回滚、正文及内容哈希。malformed_carrier_has_no_source 单元测试验证重复状态键和零 ID。
