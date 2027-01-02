# CLAUDE.md — Jessica 项目宪法

本文件是跨会话的持久约定。每次会话开始前先阅读并遵守本文件；本文件的约束优先于临时指令，除非用户明确要求变更。

## 项目定位

Jessica 是一个确定性 Rust Agent 运行时，WASM 沙箱扩展，事件溯源持久化。

信条：**不信模型自述，只信可验证轨迹。**

## 会话启动检查

开始任何 Task 前，先确认：

1. 本次会话只执行 PLAN.md 中指定的一个 Task，不越界实现后续 Task。
2. 已了解 Workspace 依赖单向规则与禁止事项。
3. 按 `docs/adr/0003-narrow-freeze-scope-and-event-contract-decoupling.md` 的分级冻结策略区分 A/B/C 级公共 API；A 级变更必须先询问用户并单开 Task。
4. Task 完成后运行验收命令、贴出结果，并更新 PLAN.md 的进度追踪。

## Workspace 布局与依赖单向规则

Workspace 使用 `resolver = "2"`，成员 crate 如下：

| Crate | 角色 | 允许的内部依赖 |
| --- | --- | --- |
| `jessica-core` | 公共类型与 Trait 契约（冻结层） | 无 |
| `jessica-runtime` | Agent 循环、会话恢复 | `jessica-core` |
| `jessica-sandbox` | wasmtime 沙箱与 WASI 能力控制 | `jessica-core` |
| `jessica-harness` | Middleware、Guard、Sensor、Acceptance、Supervisor 与 OS 隔离 | `jessica-core`、`jessica-observability` |
| `jessica-providers` | OpenAI 兼容 Provider | `jessica-core`、`jessica-observability` |
| `jessica-memory` | 事件存储与记忆 | `jessica-core` |
| `jessica-engine` | 受治理 turn 生命周期、ports 与治理顺序 | `jessica-core`、`jessica-runtime`、`jessica-harness`、`jessica-memory`、`jessica-observability`（metrics） |
| `jessica-tools` | 原生工具与 WASM 工具注册 | `jessica-core`（Task 3.3 起可依赖 `jessica-sandbox`） |
| `jessica-config` | 纯配置 schema、解析、校验与热加载 | 无内部依赖 |
| `jessica-observability` | 中性日志与运行指标原语（MetricsRegistry/快照/sink/脱敏） | 无内部依赖 |
| `jessica-mcp` | MCP stdio 客户端与工具发现 | `jessica-core`、`jessica-observability` |
| `jessica-evidence` | trace 证据审计、replay、digest、bundle、signature、lifecycle | `jessica-core`、`jessica-memory`、`jessica-engine`、`jessica-runtime` |
| `jessica-app` | 运行时装配、engine ports、工具/记忆/技能适配 | `jessica-core`、`jessica-config`、`jessica-engine`、`jessica-runtime`、`jessica-harness`、`jessica-providers`、`jessica-tools`、`jessica-memory`、`jessica-observability` |
| `jessica-acp` | ACP v1 服务、会话、持久化索引、事件投影、终端后端 | `jessica-core`、`jessica-engine`、`jessica-runtime`、`jessica-tools`、`jessica-mcp`、`jessica-app`、`jessica-observability` |
| `jessica-cli` | 薄命令行适配器：参数解析、模式分发、渲染、进程退出 | 上述库 crate（含 `jessica-config`、`jessica-evidence`、`jessica-app`、`jessica-acp`） |
| `xtask` | 开发/CI 依赖边界检查工具（不发布） | 无内部依赖 |

依赖规则（必须遵守）：

- `jessica-core` 不得依赖任何其他内部 crate，也不得引入 wasmtime、sqlx/rusqlite、HTTP 客户端等实现层重依赖。
- `jessica-runtime`、`jessica-sandbox` 只依赖 `jessica-core`；`jessica-harness`、`jessica-providers`、`jessica-mcp` 可额外依赖 `jessica-observability` 的指标原语。
- `libc` 仅允许 `jessica-harness` 的隔离模块直接依赖；Linux 进程组、rlimits、`no_new_privs`、Landlock 文件系统边界与默认禁网实现不得扩散到其他 crate。`[command_isolation]` 与 `[tools.bash].sandbox` 可热重载；`isolated` 必须在装配和每次执行前预检，能力不足时 fail-closed，禁止静默降级为 `process`。Landlock/seccomp 能力要求、`$HOME`/凭据路径拒绝、`writable_roots` 校验和专用 `TMPDIR` 约束见 ADR-0005 Slice 5。
- `jessica-engine` 只依赖 `jessica-core`、`jessica-runtime`、`jessica-harness`、`jessica-memory` 和 `jessica-observability` 的指标原语；不得依赖 `jessica-cli`、`jessica-providers`、`jessica-tools`、`jessica-sandbox` 或日志订阅器。
- `jessica-config` 是纯配置库，不依赖 engine/harness/providers/runtime/tools；配置到运行时类型的转换由 `jessica-app::config_map` 承担。
- `jessica-mcp` 不依赖 `jessica-cli`、`jessica-app`、`jessica-tools`；它以中性 `McpToolDescriptor` 暴露工具。
- `jessica-evidence` 不依赖 `jessica-config`、`jessica-app`、`jessica-acp`、`jessica-cli`。
- `jessica-app` 不依赖 `jessica-acp`、`jessica-cli`；`jessica-acp` 不依赖 `jessica-cli`，正常依赖中也不直接依赖 `jessica-config`。
- `jessica-cli` 只保留参数解析、模式分发、输出渲染、进程信号与装配，不直接依赖 `agent-client-protocol`、`toml`、`ed25519-dalek`、`getrandom` 等实现性依赖。
- `jessica-observability` 不依赖任何领域 crate；只有组合根启用 `logging` feature 并安装全局 subscriber，`jessica-acp` 等库 crate 不得写 stdout 或初始化全局订阅器。
- 日志配置 `logging.level` 和 `logging.filter` target 指令可热重载；`format`、`sink`、`file`、`ring_capacity`、`redact`、`file_max_bytes` 为启动期设置，变更会拒绝配置重载。
- 运行指标通过注入式 `jessica_observability::metrics::MetricsRegistry` 共享，不使用全局可变单例；标签必须是静态低基数维度，禁止 session id、prompt、原始错误文本和路径。`RuntimeManager::metrics_snapshot()` 提供确定性快照；`[metrics]` 为启动期配置，默认 `export = "none"`，文件导出走原子替换且不触碰 ACP stdout。
- 依赖审计以根目录 `deny.toml` 为唯一策略：advisories（漏洞/unsound/unmaintained/yanked）、licenses、bans、sources 均由 `cargo deny --locked check all` 强制。新增第三方 crate 或调整基线例外必须先更新 `deny.toml` 并记录 owner、原因和复核日期；内部 crate 使用 `publish = false`，不得借此豁免第三方许可证。
- 任何内部依赖只能指向更低层，禁止反向依赖或循环依赖；根目录 `architecture.toml` 是依赖与打印卫生策略唯一来源，`cargo run -p xtask -- check-boundaries --locked` 通过 `cargo metadata` 检查内部依赖白名单、受控外部依赖归属、workspace 依赖继承和库 crate 直接 print 宏；CLI 用户可见渲染例外必须显式登记在 `[hygiene.allow_cli_output]`。`cargo run -p xtask -- check-dead-code-policy --locked` 检查 `src/**/*.rs` 中每一处 `allow(dead_code)` 都已在 `[dead_code.allow]` 登记理由。

## 公共 API 冻结与版本策略

冻结不是“所有公共类型一律不可动”，而是按 ADR-0003 分为 A/B/C 三级：

- **A 级（真正冻结，变更需单开 Task 并评审）**
  - `RuntimeEvent` 既有变体与 serde 标签；
  - `EventEnvelope` / `EventAttribution` / `TracePayload` 的信封结构，以及 `TraceEvent` 的 `turn_id`、`attempt`、`session_id`、`parent_call_id` 归属字段；
  - `jessica-core` 能力 Trait：`LlmProvider`、`Tool`、`Guard`、`Policy`、`MemoryStore` 等；
  - `Engine::{run_turn_request, resume_turn}` 等高层入口签名与治理不变量。
- **B 级（版本化可扩展）**
  - 领域事件 `kind` 与载荷；
  - `EventSchema` / `EventRegistry` 注册表；
  - 事件描述符中的 legacy mirror、replay、projection 元数据；
  - 通过 builder 与 `#[non_exhaustive]` 扩展的配置类型。
- **C 级（内部实现，可随实现演进）**
  - `TurnJournal`、`EventPump`、`EventStore` 内部结构；
  - trace verifier、replay、ACP projector 的内部 dispatch；
  - 具体投影 DTO。

规则：

- 新增事件 `kind` 或新增可选字段属于兼容变更；
- 修改已有事件必填字段或语义必须提升该事件的 `version`，不得借用全局 trace 版本；
- 修改 `RuntimeEvent`、事件信封结构或 `Engine` 入口才需要单独评审；
- `AgentEvent` 仅作为旧 v1–v4 trace 与运行时广播的兼容解码层保留，不再新增领域变体；领域变体已标记 deprecated，新代码使用 `DomainEvent` / `EventEnvelope`。

engine 的受治理入口不得用 feature 或 `doc(hidden)` 隐藏：`Engine::run_turn_request` 与 `Engine::resume_turn` 是完整 turn 入口，`Engine::run_turn` 是只绑定 `TraceStore` 的简化入口。

版本遵循 semver：1.0 之前 minor 版本可含破坏性变更，patch 只含修复与文档；1.0 起按标准 semver。依赖边界用以下命令验证：

```bash
cargo tree -p jessica-engine --edges normal
cargo run -p xtask -- check-boundaries --locked
cargo run -p xtask -- check-dead-code-policy --locked
cargo deny --locked check all
```

## 编码纪律

- 所有公共 API（`pub` 类型、函数、Trait、方法、字段）必须有 doc comment（`///`）。
- 错误处理使用 `thiserror` 定义结构化 enum；禁止 `unwrap`/`expect`（测试代码除外）；库代码不得把 panic 当作控制流。
- 异步统一使用 Tokio；禁止在 async 上下文中混入阻塞调用（`std::fs`、`std::thread::sleep`、阻塞 IO 等），确需阻塞时使用 `spawn_blocking`。
- 测试必须是行为测试：构造真实边界条件并断言可观察行为；禁止“调用后断言返回 Ok”这类自证式测试；mock 必须构造真实的边界条件。
- 运行时结构化日志使用 `tracing` 并通过 `jessica-observability` 组合；库 crate 禁止用 `print!` / `println!` / `eprint!` / `eprintln!` 输出诊断信息（CLI 面向用户的输出仅允许在显式登记的 `[hygiene.allow_cli_output]` 文件中），ACP stdout 永远不是日志 sink，且 ACP 拒绝内存 `ring` sink。

## 禁止事项

- 不得引入未在 Cargo.toml 中显式批准的第三方 crate；新增依赖必须先修改 workspace 的 Cargo.toml，并在对应 Task 中说明理由。
- 不得提前实现后续 Phase 的 Trait 方法或功能（例如 Phase 0.2 只定义 Trait 骨架、不实现 Guard；Phase 1 不实现重试/熔断）。
- 不得违反 ADR-0003 的 A 级冻结面；确需修改 A 级契约时，先停下询问用户，并单独开 Task。
- 不得在 Task 范围外顺手重构；发现的问题记录到 PLAN.md 的 Deferred 列表，由用户决定是否单开 Task。
- 验收命令失败时不得声明任务完成。

## 验收命令速查

每个 Task 完成前必须运行完整验收：

```bash
cargo fmt --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace
```

单 crate 快速检查：

```bash
cargo test -p <crate>
cargo clippy -p <crate> --locked -- -D warnings
```

engine 侧变更额外检查依赖边界与公开示例：

```bash
cargo tree -p jessica-engine --edges normal
cargo run -p jessica-engine --example governed_turn
```

每个 Task 完成后必须更新 PLAN.md 中的复选框状态，并记录实际耗时和偏离计划的地方。

## Claude Code 执行纪律

1. 一次会话只做一个 Task。完成后主动运行该 Task 的所有验收命令，并把结果贴出来。
2. 验收命令失败时不得声明完成，应修复后重跑，或明确报告阻塞点。
3. 修改 ADR-0003 定义的 A 级公共 API 前必须先停下询问；B 级领域事件按版本演进，C 级实现可自主调整。
4. 测试必须是行为测试，不得写“调用后断言返回 Ok”这类自证式测试；mock 必须构造真实的边界条件。
5. 不要在 Task 范围外顺手重构，发现的问题记录到 PLAN.md 的 “Deferred” 列表，由用户决定是否单开 Task。
6. 每个 Task 结束前更新 PLAN.md：勾选完成、记录实际耗时和偏离计划的地方。
