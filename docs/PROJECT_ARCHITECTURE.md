# 项目映射

Standards: Rust v2.0.1 428e3e152d30a097f80210aba0eb71385bc2b48f

## 实际结构

单一库包 `outbox-sdk`，无 workspace 成员、无可执行程序、无 testkit。模块按职责划分：

```text
outbox-sdk-rust/
  AGENTS.md
  Cargo.toml            Cargo.lock
  docs/
    TDD.md              红绿重构执行记录
    PROJECT_ARCHITECTURE.md
    POSTGRESQL.md       SQL 契约（与 Go SDK 对齐用）
  schemas/v1/event-envelope.schema.json
  fixtures/v1/{valid,invalid}/*.json
  src/
    lib.rs              公共入口，按 feature 挂载模块
    protocol.rs         事件信封编解码与不可变性（无 I/O）
    routing.rs          静态拓扑与精确授权（无 I/O）
    postgres/source.rs  逐事件来源的长度、格式和重复键校验
    postgres.rs         生产端 OutboxWriter（SeaORM，宿主事务）
    inbox.rs            消费端 Inbox 去重与隔离持久化（SeaORM）
    source.rs           Broker Source 端口（Record/Source/SourceError，无 feature 依赖）
    consumer.rs         消费循环与 Handler/TransactionProvider 端口（依赖倒置，依赖 SeaORM，重导出 source）
    iggy.rs             Iggy Source 适配器（feature iggy，只依赖 source）
  tests/
    protocol.rs routing.rs postgres.rs inbox.rs consumer.rs iggy_live.rs
```

- `protocol`、`routing`、`source` 无外部存储与网络依赖，只依赖 chrono/serde/uuid/sha2/async-trait，符合 R02 对核心层的要求。
- `postgres`、`inbox`、`consumer` 使用 SeaORM；`consumer` 通过 `Source`/`Handler`/`TransactionProvider` trait 隔离 Broker 与宿主事务，`source` 独立于 `postgres` feature，实际 Iggy 客户端在 `iggy` 模块、`feature = "iggy"` 时编译。
- 无独立可执行、配置加载器、运行配置文件或隐式全局配置；宿主注入全部依赖与设置。

## 领域、事务与查询

C03：SDK 只定义 SQL 契约并调用 SeaORM 的集合式查询/插入，不创建存储过程或业务函数，不做逐条循环。

- `outbox_event`（生产端）：唯一写入方为 `OutboxWriter::write_batch`。单条 `write` 走同一批量路径。同批先按 event_id 去重并比对原文，异内容在写库前返回 `PostgresError::Conflict`；`INSERT ... ON CONFLICT (event_id) DO NOTHING` 后复读比对，捕获并发同键异内容。SDK 写入身份、原文、路由和可选来源列（`event_id, envelope, content_hash, event_type, source, subject_id, correlation_id, route, event_version, occurred_at, stream, topic, traceparent, tracestate`），其余 Relay/运维推进的列（`status, retry_count, version, lease_*, next_attempt_at, last_error, published_at, observation_version, reported_observation_version, created_at, updated_at`）留数据库默认值；SDK 不 commit/rollback 宿主事务。
- `inbox_event`（消费端去重）：唯一写入方为 `Inbox::register`，键为 `(consumer, event_id)`，`content_hash` 保存 SHA-256 内容哈希。`ON CONFLICT DO NOTHING` + 冲突后复读区分 `New`/`Duplicate`/`Conflict`，同键异内容不覆盖已提交身份。
- `inbox_exception`（消费端隔离）：唯一写入方为 `Inbox::quarantine`，键为 `(consumer, stream, topic, partition_id, source_offset, reason)`，`event_id` 允许为空以容纳无 ID 的损坏消息，`envelope`/`content_hash` 保存原始字节；按位置幂等。
- 事务边界：生产端借用宿主 `DatabaseTransaction`；消费端通过宿主 `TransactionProvider` 开启自己的事务，`Inbox + Handler 业务写入 + 派生事件(经 OutboxWriter)` 同事务，只有该事务 commit 后才 `Source::commit(原位置)`。
- 并发与回滚：`tests/postgres.rs` 用延迟外键在提交时触发约束错误，独立连接回读验证无部分提交；`LOCK TABLE` 验证被阻塞写入可取消。`tests/consumer.rs` 用 MockDatabase 验证去重、顺序、位点提交、重试回滚与隔离。

## 配置与部署

C05：不适用。本库无可部署进程、无运行配置。连接、身份、权限、消息拓扑、期限、资源与恢复策略由宿主注入（`IggySourceConfig`、`RetryPolicy`、`StaticTopology`、`TransactionProvider`）。示例与测试均使用占位或隔离值，不提交任何凭据。

## 验证命令

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo build --locked
cargo test --locked
cargo check --no-default-features
cargo check --no-default-features --features postgres
cargo check --no-default-features --features iggy
```

真实隔离环境（可选，需自建一次性容器，不触碰共享 `iggy`/`postgresql-18`）：

```sh
OUTBOX_TEST_POSTGRES_URL=postgres://... cargo test --locked -- --ignored
OUTBOX_TEST_IGGY_URL=iggy://iggy:iggy@127.0.0.1:8290 cargo test --no-default-features --features iggy --test iggy_live -- --ignored
```

`tests/postgres.rs` 与 `tests/inbox.rs` 默认忽略，仅在提供一次性 PostgreSQL 库时执行。`tests/iggy_live.rs` 同样默认忽略：连接真实 Iggy Broker（`OUTBOX_TEST_IGGY_URL`，未设置时用本地 `iggy://iggy:iggy@127.0.0.1:8290`），使用唯一命名 stream 验证 commit 后的位点在消费者 `shutdown` 重连后仍从已提交位置继续消费，并在结束时删除该 stream，不触碰共享数据。

## 例外

- R01/R02 的多入口成员与 worker/http 边界不适用：本库无程序入口、无 HTTP、无 worker 包。依赖图按库包整体核对，SeaORM/Iggy 仅经 `postgres`/`inbox`/`consumer`/`iggy` 使用，`protocol`/`routing` 不接触它们。
- C05 配置文件条款不适用，原因见上。

## 差距与计划

- Relay（生产端直发 Iggy、租约、退避、观测上报）是独立可部署进程，不在本库范围。
- 真实 Iggy Broker 的 IggySource 位点持久化联验已由 `tests/iggy_live.rs`（默认忽略）覆盖，并已对本地 Iggy 实测通过；Relay 发送确认链路仍随 Relay 进程不在本库范围。
- 修复/重放审计与保留窗拒绝（拒绝超出去重保留窗口的无依据重放）由消费侧维护操作在宿主编排；SDK 提供隔离表与去重契约作为依据，不引入隐式时钟。
- `docs/POSTGRESQL.md` 记录 SQL 契约，供 outbox-service/outbox-sdk-go 后续对齐，不在本库内跨仓库修改。
