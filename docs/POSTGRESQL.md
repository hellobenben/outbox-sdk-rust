# PostgreSQL SQL 契约

本文件记录 `outbox-sdk` 使用的本地表契约，与 `outbox-service` 的迁移脚本
`migrations/local/2026-12-24_001_outbox_inbox.sql` 逐列对齐，供 `outbox-service` 与
`outbox-sdk-go` 后续复用。此库不修改其他仓库。迁移脚本由各宿主按需生成，命名遵循
`YYYY-MM-DD_NNN_name.sql`（数据库脚本命名格式见工作空间宪法）。

SDK 使用**非限定表名**（`outbox_event`、`inbox_event`、`inbox_exception`），宿主通过
schema/search_path 决定落库位置，SDK 不硬编码 schema。

## outbox_event（生产端待发事件）

宿主将可写 schema 放在 search_path 首位，在原表建成后执行 `schema/postgresql/2026-12-31_001_event_source.sql`。使用 outbox-service 管理的业务库时由服务迁移统一执行，并复核角色。仅给生产者插入和验证、Relay 读取的必要权限。两个可空 text 列 traceparent 和 tracestate 分别限制为 55 和最多 512 字节。旧行保持 NULL，来源随事件删除，回退旧写入程序可保留列。

宿主在进入事务前按事件 ID 收集可信 SDK 注入的值，通过 `OutboxWriter::with_sources` 生成该批次专用的写入器，沿用原单写、批写和事务方法。缺失或不合法的可选来源不阻止写入。不可使用信封 trace_id 充当父级。重放保留原行，不修改信封、内容哈希或已保存来源。

```sql
CREATE TABLE outbox_event (
    traceparent text,
    tracestate text,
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
);
```

- 写入方：`OutboxWriter::write_batch`，只写身份/原文/路由列
  `event_id, envelope, content_hash, event_type, source, subject_id, correlation_id, route,
  event_version, occurred_at, stream, topic`；其余由 Relay/运维推进的列
  `status, retry_count, version, lease_owner, lease_until, next_attempt_at, last_error,
  published_at, observation_version, reported_observation_version, created_at, updated_at`
  全部留数据库默认值。
- `content_hash` 为 `envelope` 原文的 SHA-256；重复 `event_id` 只能复用相同内容，
  异内容按冲突返回 `PostgresError::Conflict`。
- `status` 流转 `pending → publishing → published`，或 `failed`，由 Relay 推进。

## inbox_event（消费端去重）

```sql
CREATE TABLE inbox_event (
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
);
```

- 写入方：`Inbox::register`，键为 `(consumer, event_id)`，`content_hash` 为原文 SHA-256。
- `ON CONFLICT DO NOTHING` + 冲突后复读区分 `New`/`Duplicate`/`Conflict`；同键异内容不覆盖
  已提交身份，改走 `inbox_exception` 隔离。
- SDK 只写 `status = 'processed'`、`detail` 为空；`retryable`/`rejected`/`parked` 与
  `observation_version` 推进由消费侧维护操作/宿主编排。

## inbox_exception（消费端隔离与修复/重放审计）

```sql
CREATE TABLE inbox_exception (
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
);
```

- 写入方：`Inbox::quarantine`，按 `(consumer, stream, topic, partition_id, source_offset, reason)`
  定位与幂等；`event_id` 允许为空，容纳无有效 ID 的损坏消息，`envelope`/`content_hash` 保存原始字节。
- `reason` 取值：`corrupt_envelope`、`unauthorized`、`conflict`、`permanent`、`retry_exhausted`。
- `status` 由维护操作从 `isolated` 推进到 `resolved`；SDK 只写默认 `isolated`。

## outbox_retry_audit（服务侧运维，SDK 不写）

```sql
CREATE TABLE outbox_retry_audit (
    audit_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id uuid NOT NULL REFERENCES outbox_event(event_id),
    actor text NOT NULL CHECK (length(actor) > 0),
    reason text NOT NULL CHECK (length(reason) > 0),
    created_at timestamptz NOT NULL DEFAULT now()
);
```

由 Relay/运维在重试与修复时写入，SDK 生产端与消费端均不涉及。

## 一致性要点

- 生产端 `OutboxWriter` 不 begin/commit/rollback 宿主事务；消费端
  `Inbox + Handler 业务写入 + 派生事件(经 OutboxWriter)` 同事务，位点在事务提交后按原位置提交。
- 三表均无业务触发器；时间戳、`status`、`version`、`observation_version` 等默认值由列默认值提供，
  应用只写自身负责的列。
- 迁移、角色与权限由宿主按最小权限配置，本库不硬编码凭据。
