# outbox-sdk (Rust)

PostgreSQL 事务 Outbox 与 Iggy 消费 SDK。生产端在宿主事务内写入不可变事件信封，消费端在宿主注入的事务内完成 Inbox 去重、业务处理和派生事件，并在事务提交后按原始位置手动提交 Iggy 位点。这是一个类库，不是可部署服务。

Standards: Rust v2.0.1 428e3e152d30a097f80210aba0eb71385bc2b48f

## 阅读路径

**日常开发** 先读工作空间宪法和 Git 流程，核对锁定标签及提交，按该快照的 C01、Rust 任务导航与[项目映射][project]选择适用章节。工作空间外仍可执行本地命令。

规范接入与升级按 common/PROJECT_ADOPTION.md 验收。正式发布对实际发布范围完整回归。

[project]: docs/PROJECT_ARCHITECTURE.md

## 项目约束

- 这是新类库：无可执行入口、Web 框架、服务端分层、配置文件、部署清单或空目录。
- 宿主显式注入事务、连接、Handler、Broker Source 和策略；库不读取运行时配置，不建立隐式全局状态。
- 生产端 `OutboxWriter` 只写 `outbox_event`，绝不 begin/commit/rollback 宿主事务，绝不在事务内做远程 I/O。
- 消费端 `Consumer` 只通过宿主注入的 `TransactionProvider` 开启并结束自己的事务，且只在业务事务提交后提交位点。
- 协议契约、SQL 契约与 Go SDK 同值；事件信封不可变，重复 event_id 只能复用相同内容。
- 依赖全部锁定在 Cargo.lock；Iggy 客户端与工作空间既有实现同版本。

## 验证命令

执行位置为项目根。

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo build --locked
cargo test --locked
cargo check --no-default-features
cargo check --no-default-features --features postgres
cargo check --no-default-features --features iggy
```

真实 PostgreSQL/Iggy 隔离验证另见[项目映射][project]的验证命令；专项条件与完整回归见该文档。
