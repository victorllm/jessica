# ADR-0004: 将 CLI 领域能力库化并拆解巨石模块

- **状态**：Accepted
- **日期**：2026-12-29
- **决策者**：Jessica maintainers
- **相关文档**：`docs/Arch.md`、`CLAUDE.md`、`docs/archive/arch-eval-2026-12-29.md`、`docs/adr/0003-narrow-freeze-scope-and-event-contract-decoupling.md`
- **实现顺序**：边界准备与错误解耦 → `jessica-config` → `jessica-mcp` → `jessica-evidence` → `jessica-app` 与 `jessica-acp` → CLI 壳与长函数收尾
- **实现状态**：Slice 0–5 已完成（2026-12-29）

## 背景

`jessica-cli` 目前是纯 binary crate，包含 28 个源码模块、约 3.9 万行源码（含 `src/tools/`）以及约 2.1 万行 CLI E2E 测试。大量领域能力、协议实现、配置解析和命令行适配混在同一 crate 中：

| 文件 | 规模 | 主要问题 |
| --- | ---: | --- |
| `trace_verify.rs` | 4,822 行 | 证据校验、签名校验、CLI 编排、文本渲染、legacy mirror 和 child 语义集中在一起 |
| `config.rs` | 3,744 行 | 配置 schema、TOML 解析、跨字段校验、到 engine/harness/runtime/tools/providers 的类型转换混合 |
| `acp.rs` | 3,653 行 | ACP 服务、prompt worker、协议映射、权限处理、输出队列、MCP 装配混合 |
| `main.rs` | 3,524 行 | 启动流程、全部子命令参数解析、Usage、REPL、信号处理混在一起 |
| `app.rs` | 3,181 行 | `CliRuntime`、`TurnScope`、WASM 加载、工具装配、大量错误变体集中 |
| `trace_replay.rs` | 2,801 行 | replay 准备、child lane 回放、事件比较和 CLI 入口混合 |
| `data_lifecycle.rs` | 1,461 行 | 跨 store 删除编排、报告生成、CLI 命令混合 |
| `mcp.rs` | 1,256 行 | MCP 客户端与 CLI 工具目录描述直接耦合 |

当前还存在以下结构性耦合：

1. **God error**：`CliError` 同时承载参数解析、provider、config、policy、ACP、trace、signature、data lifecycle、skills、WASM、shutdown 等全部错误语义。
2. **`app` 成为依赖中心**：`acp`、`trace_*`、`data_lifecycle`、`policy_command`、`tools` 等模块通过 `crate::app` 访问 `CliError`、运行时装配或 WASM 辅助函数。
3. **`HarnessConfig` 穿透领域模块**：ACP、证据审计和数据生命周期直接依赖 CLI 配置类型，使这些能力无法作为独立库复用。
4. **模块级超长函数**：`trace_verify::on_child_event`（约 401 行）、`data_lifecycle::run_prune`（约 360 行）和 `forget_session`（约 318 行）、`trace_bundle::build_bundle_report`（约 236 行）、`trace_replay::replay_child_lane`（约 180 行）和 `prepare_attempt`（约 176 行）、`main::run`（约 164 行）、`acp::run`（约 152 行）和 `run_prompt_worker`（约 150 行）等，均已超出可审查范围。
5. **复用与测试成本高**：外部服务、嵌入方或独立工具无法直接调用 trace 审计、ACP 会话、MCP 客户端或配置校验能力，只能通过 CLI 子进程或复制代码。

P1 的目标不是简单地按文件拆 crate，而是建立清晰的应用分层：领域能力成为可复用库，`jessica-cli` 只保留命令行解析、启动装配和用户可见输出。

## 决策

### 1. 目标 crate 结构与依赖方向

新增以下库 crate：

```text
jessica-core
  ├── jessica-runtime / jessica-harness / jessica-providers
  ├── jessica-memory / jessica-tools / jessica-sandbox
  ├── jessica-engine
  ├── jessica-config      （纯配置模型、解析、校验、热加载）
  ├── jessica-mcp         （MCP stdio 客户端与工具发现）
  ├── jessica-evidence    （trace 证据审计、digest、bundle、signature、replay）
  ├── jessica-app         （应用装配与 engine ports）
  ├── jessica-acp         （ACP 服务、会话、存储、事件投影）
  └── jessica-cli         （薄命令行适配器）
```

依赖规则：

- `jessica-config` 只依赖通用序列化/解析/异步运行时依赖，不依赖 `jessica-engine`、`jessica-harness`、`jessica-providers`、`jessica-tools`。
- `jessica-mcp` 只依赖 `jessica-core` 和 Tokio/serde/thiserror 等基础依赖，不依赖 `jessica-cli`、`jessica-app`、`jessica-tools`。
- `jessica-evidence` 依赖 `jessica-core`、`jessica-memory`、`jessica-engine`、`jessica-runtime`，不依赖 `jessica-config`、`jessica-app`、`jessica-acp`、`jessica-cli`。
- `jessica-app` 依赖 `jessica-config` 及 engine 以下实现 crate，不依赖 `jessica-acp`、`jessica-cli`。
- `jessica-acp` 依赖 `jessica-app`、`jessica-mcp` 及 engine 以下实现 crate，不依赖 `jessica-cli`。
- `jessica-cli` 依赖以上全部库 crate，只做参数解析、启动装配、命令分发、文本/JSON 渲染和退出码处理。
- `jessica-engine` 不依赖任何新增 CLI/应用层 crate；`cargo tree -p jessica-engine --edges normal` 必须保持稳定。

### 2. `jessica-config`：纯配置领域库

**职责**

- 配置 schema：`ProfileConfig`、`ToolsConfig`、`PolicyConfig`、`BudgetConfig`、`ContextConfig`、`DelegationConfig`、`ReliabilityConfig`、`EventsConfig`、`MemoryConfig`、`SkillsConfig`、`WasmConfig`、`SensorConfig`、`AcceptanceConfig`、`AcpConfig`。
- TOML 解析、默认值、profile preset 合并、跨字段校验。
- 配置变更比较：`changed_immutable_section()`。
- 可选配置热加载：`ConfigWatcher` 以事件/channel 发布 `Reloaded`、`Rejected`、`Error`，不直接写终端。

**建议内部结构**

```text
jessica-config/src/
  lib.rs
  error.rs
  schema/
    profile.rs
    tools.rs
    governance.rs
    runtime.rs
    stores.rs
    acceptance.rs
  load.rs
  validate.rs
  watch.rs
```

**API 边界**

```rust
pub struct HarnessConfig { /* schema */ }
pub enum ConfigError { /* 结构化错误 */ }

pub fn parse_toml(input: &str) -> Result<HarnessConfig, ConfigError>;
pub async fn load(path: &Path) -> Result<HarnessConfig, ConfigError>;
pub fn changed_immutable_section(
    current: &HarnessConfig,
    next: &HarnessConfig,
) -> Option<&'static str>;

pub struct ConfigWatcher;
pub enum ConfigWatchEvent {
    Reloaded(Arc<HarnessConfig>),
    Rejected { section: &'static str },
    Error(String),
}
```

配置到 `EngineConfig`、`HarnessConfig`（harness 层）、`ToolConfig`、`ReliabilityConfig` 的转换放到 `jessica-app::config_map`，避免配置 crate 被 wasmtime、HTTP 客户端等实现依赖拖重。

### 3. `jessica-mcp`：MCP stdio 客户端库

**职责**

- stdio MCP 子进程启动、initialize 握手、`tools/list` 分页、`tools/call` 调用。
- JSON-RPC 行协议、超时、bounded line read、stderr drain、子进程回收。
- 工具命名 `mcp__<server>__<tool>`、工具发现和 annotation 提取。

**关键解耦**

`mcp.rs` 当前依赖 `crate::tools::{CatalogCandidate, ToolAnnotations, ToolMetadata, ToolSource}`。抽取后改为 MCP 自有中性描述：

```rust
pub struct McpToolDescriptor {
    pub server: String,
    pub name: String,
    pub tool: Arc<dyn jessica_core::tool::Tool>,
    pub annotations: McpAnnotations,
}

pub struct McpAnnotations {
    pub read_only: bool,
    pub destructive: bool,
    pub open_world: bool,
}
```

由 `jessica-app` 或 `jessica-acp` 适配到 CLI 的工具目录描述，避免 MCP crate 反向依赖工具装配层。

**依赖边界**

- 依赖 `jessica-core`、`tokio`、`serde`、`serde_json`、`thiserror`、`tokio-util`。
- 不依赖 `jessica-cli`、`jessica-app`、`jessica-tools`。
- 错误保持 content-free，不包含环境变量、工具参数和服务器返回体。

### 4. `jessica-evidence`：证据审计与导出库

**职责**

- `verify`：结构、语义、legacy mirror、child bracket、签名、replay 校验。
- `replay`：基于 engine replay 的执行等价性检查。
- `digest` / `audit`：链摘要与一致性审计。
- `manifest`：turn-set manifest。
- `sign`：Ed25519 密钥、信封、信任源。
- `bundle`：bundle 导出与离线验证。
- `lifecycle`：trace 级 prune/forget 计划与执行。

**建议内部结构**

```text
jessica-evidence/src/
  lib.rs
  error.rs
  model.rs
  verify/
    mod.rs
    structure.rs
    semantics.rs
    permissions.rs
    child.rs
    context.rs
    mirror.rs
    signatures.rs
  replay/
    mod.rs
    prepare.rs
    attempt.rs
    child_lane.rs
    script.rs
  digest.rs
  audit.rs
  manifest.rs
  sign/
  bundle/
  lifecycle/
```

**边界**

- 依赖 `jessica-core`、`jessica-memory`、`jessica-engine`、`jessica-runtime` 以及现有加密/序列化依赖。
- 不依赖 `jessica-config`、`jessica-app`、`jessica-acp`、`jessica-cli`。
- 不包含 `std::process::exit`、不解析 CLI 参数、不直接 `println!` / `eprintln!`。
- 只返回 `Serialize` 报告和结构化 `EvidenceError`；文本渲染留在 `jessica-cli`。

**建议 API**

```rust
pub async fn verify_store(
    database: &Path,
    selection: &TraceSelection,
    options: &VerifyOptions,
) -> Result<TraceVerifyReport, EvidenceError>;

pub async fn export_bundle(
    database: &Path,
    selection: &TraceSelection,
    options: &BundleExportOptions,
) -> Result<BundleSummary, EvidenceError>;

pub async fn verify_bundle(
    bundle: &Path,
    options: &BundleVerifyOptions,
) -> Result<BundleVerifyReport, EvidenceError>;

pub async fn digest_store(/* ... */) -> Result<DigestReport, EvidenceError>;
pub async fn audit_store(/* ... */) -> Result<AuditReport, EvidenceError>;
```

### 5. `jessica-app`：运行时装配与应用服务层

`app.rs` 当前承担运行时装配、engine ports、WASM 加载、工具目录和 CLI 错误聚合。拆出 `jessica-app`：

```text
jessica-app/src/
  lib.rs
  error.rs              # AppError，不包含 CLI 参数解析错误
  runtime.rs            # RuntimeAssembly / run_turn / run_turn_request / shutdown
  turn.rs               # TurnScope, TurnRequest, LoadedWasmTool
  config_map.rs         # HarnessConfig -> EngineConfig/ToolConfig/ReliabilityConfig
  provider.rs           # provider 构造与 reliability 包装
  ports/
    engine_ports.rs
    governance.rs
    approval.rs
    delegation.rs
    memory.rs
    skills.rs
    tools/
      mod.rs
      catalog.rs
      descriptor.rs
      runner.rs
      wasm.rs
  event_render.rs       # 运行时 console/observer 投影
```

**职责**

- 配置到 engine/harness/runtime/tools 的具体映射。
- `RuntimeAssembly`：provider、config watch receiver、WASM 工具、event recorder、memory、skills、shutdown。
- engine ports 实现：tool provider、policy、permission gate、acceptance、memory/skill port、session store、trace store。
- WASM 工具加载、工具 catalog 构建、MCP descriptor 到 catalog candidate 的适配。

**边界**

- 依赖 `jessica-config`、`jessica-core`、`jessica-engine`、`jessica-runtime`、`jessica-harness`、`jessica-providers`、`jessica-tools`、`jessica-memory`。
- 不依赖 `jessica-acp`、`jessica-cli`。
- 不解析命令行参数、不调用 `std::process::exit`、不直接写 CLI 文本输出。

### 6. `jessica-acp`：ACP 协议与会话库

**职责**

- ACP v1 stdio 服务循环、initialize/session/prompt/cancel 处理。
- ACP 会话注册表、历史裁剪、prompt 互斥、取消语义。
- ACP session index 持久化和生命周期清理。
- ACP 事件到 `SessionUpdate` 的映射。
- ACP terminal capability 的 `CommandRunner` 实现。
- MCP 会话装配：把协议传来的 MCP server 配置转成 `jessica-mcp` 配置并管理生命周期。

**建议内部结构**

```text
jessica-acp/src/
  lib.rs                # run_stdio / AcpServer
  options.rs            # AcpOptions, HistoryLimits
  error.rs              # AcpError
  server.rs             # transport loop、请求分发、shutdown
  protocol.rs           # initialize、cursor、JSON-RPC 错误映射
  prompt/
    mod.rs              # handle_prompt / execute_prompt
    worker.rs           # prompt worker 与取消/输出队列
    outcome.rs          # TurnOutcome -> StopReason/PromptReply
  permissions.rs        # request_permission、选项构造、permission gate
  events.rs             # acp_events
  session/
    registry.rs
    history.rs
    prompt_text.rs
  store.rs              # acp_store
  terminal.rs           # acp_terminal
  output.rs             # AcpOutputQueue、writer loop、barrier
  mcp.rs                # ACP MCP server 配置映射与启动
  host.rs               # AcpHost port：运行 turn、配置快照、权限、工具
```

**关键解耦**

ACP 不再直接依赖 `CliRuntime`、`CliError`、`HotReload`、`HarnessConfig`。ACP 定义 host port：

```rust
pub trait AcpHost: Send + Sync {
    async fn run_turn(&self, request: AcpTurnRequest) -> Result<TurnOutcome, AcpError>;
    fn config_snapshot(&self) -> Arc<AcpRuntimeSnapshot>;
    fn shutdown(&self) -> impl Future<Output = ()> + Send;
}
```

由 `jessica-cli` 或 `jessica-app` 实现该 port；ACP crate 只通过 `AcpOptions` 接收限制参数，不依赖配置 crate。

### 7. `jessica-cli`：薄命令行适配器

最终只保留：

```text
jessica-cli/src/
  main.rs               # tokio::main、退出码、顶层错误输出
  args/
    mod.rs              # 顶层解析与分发
    trace.rs
    data.rs
    skills.rs
    tools.rs
    policy.rs
    acp.rs
    replay.rs
    usage.rs
  commands/
    trace.rs            # 调用 jessica-evidence + 文本/JSON 渲染
    data.rs             # 跨 store 生命周期编排或薄调用
    skills.rs
    tools.rs
    policy.rs
    replay.rs
    acp.rs
  bootstrap.rs          # 当前目录、provider、config watch、recorder、memory、skills
  render/
    text.rs
    json.rs
  repl.rs
  error.rs              # 仅 CLI 顶层错误聚合
```

CLI 不再直接持有：

- trace 验证、bundle、signature、digest、replay 逻辑；
- ACP 会话和协议状态机；
- MCP 子进程与 JSON-RPC；
- TOML schema 和配置转换；
- `CliRuntime`、engine ports、WASM/tool catalog 装配。

### 8. 错误类型与输出边界

将当前 God `CliError` 拆成：

- `jessica_config::ConfigError`
- `jessica_evidence::EvidenceError`
- `jessica_mcp::McpError`
- `jessica_app::AppError`
- `jessica_acp::AcpError`
- `jessica_cli::CliError`：只保留参数解析、顶层 I/O、退出码相关错误，通过 `#[from]` 包装领域错误。

原则：

- 领域 crate 不引用 `CliError`。
- 领域错误使用 `thiserror` 结构化 enum。
- 只有 binary 层决定 `eprintln!`、退出码和用户可见文本。
- 库内不直接写终端；`ConfigWatcher` 使用事件或 `tracing`，CLI 负责渲染。
- 不改变现有错误输出格式、JSON 报告 shape 和退出码语义。

### 9. God module 与超大函数拆分

| 当前模块 | 拆分目标 |
| --- | --- |
| `config.rs` | `schema/{profile,tools,governance,runtime,stores,acceptance}.rs` + `load.rs` + `validate.rs`（按 section 分函数）+ `watch.rs`；类型转换移到 `jessica-app::config_map` |
| `app.rs` | `runtime.rs`、`turn.rs`、`ports/*.rs`、`tools/*.rs`、`error.rs`；`CliRuntime` 改名 `RuntimeAssembly` |
| `main.rs` | `args/{trace,data,skills,tools,policy,acp,replay}.rs`、`commands/*.rs`、`bootstrap.rs`、`repl.rs`、`render/*.rs`；复用 `ArgCursor`/`FlagParser` 去掉重复 `parse_trace_*` 代码 |
| `trace_verify.rs` | `verify/{model,structure,semantics,permissions,child,context,mirror,signatures}.rs`；`on_child_event` 拆成 `record_child_start`、`record_child_event`、`record_child_end`、`check_child_brackets` |
| `trace_replay.rs` | `replay/{prepare,attempt,child_lane,script}.rs`；`replay_child_lane` 拆成 `build_script`、`run_child_script`、`compare_events` |
| `trace_bundle.rs` | `bundle/{export,verify,report,model}.rs`；`build_bundle_report` 拆成 aggregate 校验、turn 报告、signature 报告、manifest 校验 |
| `trace_sign.rs` | `sign/{key,envelope,trust,canonical}.rs`；`canonical_message` 拆成字段写入 + canonical JSON 序列化 |
| `acp.rs` | `server.rs`、`protocol.rs`、`prompt/{mod,worker,outcome}.rs`、`permissions.rs`、`output.rs`；`run` 拆成 `build_service`、`run_transport`、`handle_request`、`shutdown_loop` |
| `acp_terminal.rs` | 解除对 `acp.rs` 的依赖，独立 `terminal.rs`；共享输出类型移至 `output.rs` |
| `data_lifecycle.rs` | `commands/data/{plan,execute,receipt,render}.rs`；`run_prune` 拆成 `plan_prune`、`execute_prune`、`record_receipts`、`render_prune`；`forget_session` 拆成 `plan_session`、`delete_memory`、`delete_skills`、`delete_skill_jobs`、`delete_acp`、`delete_trace`、`render_forget` |

拆分原则：

- 每个函数只做一件事：输入解析/计划、执行、结果组装、渲染分离。
- 保留现有错误文案、JSON 字段、删除顺序和 receipt 语义，不把行为变更混入重构。
- 对共享状态机使用小结构体（如 `ChildBracketTracker`、`ChildTrajectory`）代替在单个大函数中传递大量局部变量。

### 10. 跨 store 数据生命周期的边界

`data_lifecycle.rs` 同时涉及 memory、skills、skill jobs、ACP index、artifacts 和 trace tombstone，依赖顺序与 receipt 语义较强。P1 初始阶段：

- 保留在 `jessica-cli`，但拆成 `plan` / `execute` / `receipt` / `render` 子模块。
- 只通过 `jessica-acp::AcpStore` 和 `jessica-evidence::lifecycle` 调用库 API，不复制具体存储逻辑。
- 若后续需要被服务化复用，再单开任务抽取 `jessica-maintenance` crate，避免本阶段引入 ACP ↔ evidence ↔ maintenance 的额外依赖环。

## 不变量

1. **A 级冻结不变**：不修改 `RuntimeEvent`、`EventEnvelope`、`TracePayload` 信封结构、`Engine::{run_turn_request, resume_turn}` 等 ADR-0003 A 级契约。
2. **行为契约不变**：trace schema、bundle v1/v2/v3、签名 envelope、ACP stdio 协议、CLI 参数、JSON 报告 shape、退出码和删除顺序保持不变。
3. **库无 CLI 副作用**：新增库 crate 不调用 `std::process::exit`，不直接打印用户可见文本；错误和事件通过结构化返回。
4. **依赖单向**：新增 crate 只能依赖更低层 crate；`jessica-engine` 不依赖 config/mcp/evidence/app/acp/cli。
5. **风格一致**：新增库 crate 使用 `#![deny(missing_docs)]`、`thiserror`、Tokio，不引入未在 root `Cargo.toml` 批准的新第三方 crate。
6. **渐进迁移**：每个 slice 只做移动和边界重构，必须保持现有 CLI E2E 测试通过；禁止在同一 slice 混入协议或行为变更。

## 考虑过的替代方案

### 只在 `jessica-cli` 内拆子模块，不抽 crate

拒绝。模块拆分仍无法复用 ACP、证据审计、MCP 和配置能力，也不能阻止领域模块通过 `crate::app`、`CliError` 互相耦合。

### 将 `jessica-cli` 改为 lib + bin 两个 target

拒绝。只能解决“测试能 import”的问题，不能缩小 binary 的职责面，也不能建立领域边界；最终会得到一个名为 lib 的 God crate。

### 按文件拆成大量小 crate

拒绝。会造成 crate 数量膨胀、循环依赖和构建成本上升。应遵循领域内聚：配置、MCP、证据、应用装配、ACP 各自一个 crate。

### 引入 `clap` 等新参数解析库

拒绝。当前参数解析可以先用内部 `ArgCursor`/`FlagParser` 降低重复；P1 不引入新的第三方依赖，也不改变 CLI 参数兼容性。

### 将 `data_lifecycle` 直接放入 `jessica-evidence`

拒绝。`data_lifecycle` 跨 memory、skills、ACP 和 artifacts，放入 evidence 会把跨域编排耦合进审计库。先留在 CLI 拆分函数，后续视复用需求独立成 `jessica-maintenance`。

## 实施切片

1. **Slice 0：边界准备与错误解耦**
   - 建立领域错误枚举，`jessica-cli::CliError` 仅作为顶层聚合。
   - 明确新 crate 依赖规则并加入 CI 检查。
   - 保留临时 re-export，避免一次性修改全部调用点。
2. **Slice 1：抽取 `jessica-config`**
   - 移动 config schema、TOML 加载、校验和 hot reload。
   - 拆分 `config.rs`，把 engine/harness/tools/providers 类型转换移到 `jessica-app::config_map`。
   - `ConfigWatcher` 去掉 `eprintln!`，改为事件或 `tracing`。
3. **Slice 2：抽取 `jessica-mcp`**
   - 移动 MCP 客户端，以 `McpToolDescriptor` 替换 `CatalogCandidate` 耦合。
   - ACP/App 侧增加 descriptor 到工具 catalog 的适配。
4. **Slice 3：抽取 `jessica-evidence`**
   - 移动 manifest/audit/sign/digest/verify/replay/bundle/lifecycle。
   - 拆分 `trace_verify`、`trace_replay`、`trace_bundle` 和超长函数。
   - 移出 `CliError`、`HarnessConfig` 和文本渲染。
5. **Slice 4：抽取 `jessica-app` 与 `jessica-acp`**
   - 拆分 `app.rs`、`engine_ports`、governance/approval/delegation/memory/skills/tools。
   - 移动 ACP 模块，拆出 server/prompt/protocol/permissions/output/host。
   - ACP 通过 `AcpHost` 和 `AcpOptions` 与 CLI/App 解耦。
6. **Slice 5：CLI 壳与长函数收尾**
   - 拆分 `main.rs` 的参数解析、命令分发、bootstrap、REPL、Usage 和渲染。
   - 拆分 `data_lifecycle` 的 `run_prune` / `forget_session`。
   - 清理 `jessica-cli` 不再需要的实现层依赖并更新文档。

## 验证方式

每个 slice 完成后运行仓库完整验收：

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo tree -p jessica-engine --edges normal
cargo run -p jessica-engine --example governed_turn
```

结构性检查：

- `jessica-cli/src` 不再直接依赖 `agent_client_protocol`、`toml`、`ed25519_dalek`、`getrandom`。
- `jessica-config` 不依赖 engine/harness/providers/tools。
- `jessica-mcp` 不依赖 `jessica-cli`、`jessica-app`、`jessica-tools`。
- `jessica-evidence` 不依赖 `jessica-config`、`jessica-app`、`jessica-acp`、`jessica-cli`。
- `jessica-acp` 不依赖 `jessica-cli`。
- `jessica-cli` 源码规模从约 3.9 万行降至 ≤ 8k 行（含 `src/tools` 等；长期目标 ≤ 5k）；`main.rs` 不再包含子命令业务逻辑。
- `jessica-cli/tests/*` 保持黑盒 E2E 契约；新增库 crate 自带单元/集成测试。
- trace/evidence golden 测试固定 JSON 报告、bundle、signature 和退出码，确保重构不改变外部契约。

## 实施结果（2026-12-29）

Slice 0–5 已按本 ADR 的顺序实施：

1. **Slice 0：边界准备与错误解耦**
   - 新增领域错误：`jessica_config::ConfigError`、`jessica_mcp::McpError`、`jessica_evidence::EvidenceError`、`jessica_app::AppError`、`jessica_acp::AcpError`。
   - `jessica-cli::CliError` 收窄为参数解析、顶层 I/O 与领域错误聚合；移除了已迁入领域 crate 的 trace/bundle/signature/wasm/provider/canonicalization 错误变体。
   - 新增 `jessica-cli/tests/architecture_boundaries.rs`，以契约测试固定新 crate 的依赖方向。
2. **Slice 1：`jessica-config`**
   - 抽取配置 schema、TOML 解析、校验、错误、默认值和配置热加载；`ConfigWatcher` 不再直接写 stderr，改为 `ConfigWatchEvent`/observer，CLI 负责渲染原有消息。
   - 配置到 engine/harness/provider/tools 类型的转换移至 `jessica-app::config_map`，`jessica-config` 不依赖 engine/harness/providers/runtime/tools。
3. **Slice 2：`jessica-mcp`**
   - 抽取 MCP stdio 客户端、握手、分页工具发现、工具调用与子进程回收。
   - 使用中性 `McpToolDescriptor`/`McpAnnotations` 替代 CLI 工具目录耦合；`jessica-acp` 负责映射到 `CatalogCandidate`。MCP crate 不依赖 CLI/app/tools。
4. **Slice 3：`jessica-evidence`**
   - 抽取 `trace_verify`、`trace_replay`、`trace_digest`、`trace_audit`、`trace_bundle`、`trace_manifest`、`trace_sign`、`trace_lifecycle`。
   - 用 `EvidencePaths` 显式传入已解析的事件库路径，用 `EvidenceError` 取代 `CliError`；证据库不依赖 config/app/ACP/CLI。
   - 将 `trace_verify::on_child_event` 的 400 行中心匹配拆为轨迹分发、会话括号、轮次、工具和其余事件辅助函数。
5. **Slice 4：`jessica-app` 与 `jessica-acp`**
   - 抽取 `jessica-app`：`RuntimeAssembly`、`RuntimeManager`、`assemble_runtime`、provider 构造、config map、engine ports、工具目录、memory/skills/acceptance/delegation/governance 适配和 shutdown controller。
   - 抽取 `jessica-acp`：ACP v1 server、选项、会话、持久化索引、事件 mapper、客户端终端和错误。ACP 通过 `AcpOptions` + `RuntimeManager` 接收宿主能力，不直接依赖 `jessica-config` 或 `jessica-cli`。
   - CLI 的 `acp.rs` 变为 options/manager 适配器；skills 与 tools 的 review 命令和文本呈现移回 `jessica-cli`，`jessica-app` 只保留装配与端口实现。
6. **Slice 5：CLI 壳、长函数与依赖收尾**
   - `main.rs` 拆为 `main`、`args`、`dispatch`、`repl`、`error` 等模块；`main` 只保留进程入口与退出码。
   - `data_lifecycle::forget_session` 与 `run_prune` 拆为校验、计划、逐 store 状态、操作收据和渲染辅助函数。
   - `jessica-cli` 不再直接依赖 `agent-client-protocol`、`toml`、`ed25519-dalek`、`getrandom`、`jessica-providers`、`jessica-tools`、`jessica-sandbox` 或 `jessica-mcp`；实现性依赖由对应库 crate 承担。
   - 更新 `CLAUDE.md`、`docs/Arch.md` 与 ADR-0004 的架构与依赖说明。

已完成的已知边界：`jessica-evidence` 的 `trace_*` 模块仍保留命令入口辅助函数（含面向现有 CLI 的文本渲染 helper），核心 verifier/replay/report API 可独立调用；后续可继续把最后的命令入口渲染彻底移回 `jessica-cli`。`jessica-acp/src/server.rs` 仍是协议服务主体，会话/索引/事件/终端/选项已分模块。

## 后果

### 正面后果

- `jessica-evidence`、`jessica-acp`、`jessica-mcp` 和 `jessica-config` 可被 CLI 之外的嵌入方、服务或工具直接复用。
- `jessica-cli` 体积和职责显著缩小，命令行适配与领域逻辑边界清晰。
- `jessica-config` 不再拖入 wasmtime/HTTP 等实现依赖，配置解析更易测试和复用。
- 超长函数拆分后可按状态机、计划和渲染分别审查，降低回归风险。
- 依赖图可度量、可门禁，防止重新形成 God module 或反向依赖。

### 负面后果与风险

- 迁移期间需要跨 crate 调整类型、错误和模块路径，短期 diff 较大。
- 新增 crate 增加编译单元和文档/公共 API 维护成本，必须避免过度拆分。
- ACP 和证据审计的既有行为细节多（取消、权限、output queue、mirror、child bracket、bundle），需要依赖现有 E2E 测试保护。
- `data_lifecycle` 如果长期留在 CLI，会成为剩余的跨 store 编排大模块；后续需评估是否抽 `jessica-maintenance`。

## 后续事项

- 视复用需求决定是否将 `data_lifecycle` 抽为 `jessica-maintenance`。
- 本轮不引入 `clap`；如果未来 CLI 子命令继续增长，再单独评估参数解析库。
- ACP 目前只支持 stdio MCP；HTTP/SSE transport 不在 P1 范围内。
- 新增库 crate 的公共 API 进入 B/C 级版本化治理，稳定后再考虑提升为 A 级冻结面。
