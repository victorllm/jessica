# Jessica 架构（当前实现）

> 状态快照：2026-12-31，对应 workspace 版本 `0.21.1`。
>
> 除第 13 节末尾明确标注为“设计（尚未实现）”的子节外，本文只描述**已经落地并可验收**的架构，不描述未来计划。`README.md` 面向使用与行为说明，`PLAN.md` 面向任务与进度，本文面向代码结构与运行时数据流。若三者冲突，以代码与验收测试为准。

---

## 1. 系统定位

Jessica 是一个确定性 Rust Agent 运行时，核心目标不是让模型“自述做了什么”，而是让每一次执行都留下可验证的轨迹：

- **确定性内核**：Agent 循环、预算、恢复、回放和策略判定不依赖模型自述。
- **可验证轨迹**：事件以 append-only 方式持久化，并带版本化 trace、SHA-256 链和导出摘要。
- **能力最小化**：工具是否暴露由宿主决定；执行前经过 allowlist、参数级策略、审批、超时和结果边界。
- **冻结契约层**：`jessica-core` 只定义跨层契约，不引入 WASM、数据库、HTTP 等实现概念。
- **实现层可替换**：Provider、存储、沙箱、工具和前端传输都在契约之外演进。

一句话概括：

```
模型提出意图，宿主决定能否执行；运行时只产生结构化事件，证据链负责证明发生过什么。
```

---

## 2. 架构全景

```text
┌──────────────────────────────────────────────────────────────────────┐
│ 前端 / 调用方                                                         │
│   CLI one-shot · REPL · jessica acp（stdio JSON-RPC）· replay 等子命令 │
└───────────────────────────────┬──────────────────────────────────────┘
                                │
┌───────────────────────────────▼──────────────────────────────────────┐
│ jessica-cli：薄命令行适配器                                           │
│  参数解析 · 模式分发 · 文本/JSON 渲染 · 信号处理 · 进程退出           │
│  领域能力经 jessica-config / evidence / app / acp / mcp 库调用         │
└───────────────────────────────┬──────────────────────────────────────┘
                                │
┌───────────────────────────────▼──────────────────────────────────────┐
│ jessica-engine：唯一受治理 turn 装配层                                │
│  Engine::run_turn_request / resume_turn · EngineConfig                │
│  ToolCatalog ──► Allowlist ──► PolicyV2 ──► 审批门 ──► GovernedTool   │
│  TokenCountingProvider · TurnJournal · EventPump · acceptance         │
│  memory/skill 调用点 · delegation 父侧装配 · 离线 replay               │
└───────────────────────────────┬──────────────────────────────────────┘
                                │
┌───────────────────────────────▼──────────────────────────────────────┐
│ jessica-runtime：AgentLoop                                            │
│   模型流 ──► 工具调用 ──► 工具结果 ──► 下一轮 ──► 终止原因             │
│   同时广播 AgentEvent；可选 EventSink 在广播前持久化                   │
└───────────────┬───────────────────────────────┬──────────────────────┘
                │                               │
┌───────────────▼──────────────┐  ┌─────────────▼──────────────────────┐
│ jessica-providers            │  │ 工具实现层                          │
│ OpenAI-compatible / Anthropic│  │ native · WASM · MCP · delegation    │
│ + reliability wrapper        │  │ jessica-sandbox / jessica-tools     │
└──────────────────────────────┘  └────────────────────────────────────┘
                │
┌───────────────▼──────────────────────────────────────────────────────┐
│ jessica-harness                                                       │
│ Guard · Policy · Sensor · Hook · Acceptance · Supervisor · Skills     │
└───────────────────────────────┬──────────────────────────────────────┘
                                │
┌───────────────────────────────▼──────────────────────────────────────┐
│ jessica-memory                                                        │
│ SQLite EventStore / TraceStore / TraceChain / Memory / Skill 存储     │
└──────────────────────────────────────────────────────────────────────┘

除 `jessica-tools → jessica-sandbox`、`jessica-engine → runtime/harness/memory`、指标观测所用的中性 `jessica-observability` 以及 ADR-0004 定义的领域/应用库依赖外，实现层只依赖 jessica-core；engine 拥有唯一受治理 turn 路径，CLI 只做薄适配、渲染与最终进程装配。
```

---

## 3. Workspace 与依赖方向

Workspace 使用 `resolver = "2"`，版本单一来源为根 `Cargo.toml` 的 `[workspace.package] version = "0.21.1"`。

| Crate | 角色 | 允许的内部依赖 | 关键实现依赖 |
| --- | --- | --- | --- |
| `jessica-core` | 冻结契约与公共类型 | 无 | `serde`、`serde_json`、`thiserror`、`async-trait`、`futures` |
| `jessica-runtime` | Agent 循环、恢复、单层委派 | `jessica-core` | `tokio`、`tokio-util` |
| `jessica-sandbox` | wasmtime / WASI 沙箱 | `jessica-core` | `wasmtime`、`wasmtime-wasi` |
| `jessica-harness` | Middleware、Guard、Policy、Sensor、Acceptance、Skills、Supervisor、OS 命令隔离 | `jessica-core`、`jessica-observability` | `tokio`、`tracing`、`libc` |
| `jessica-providers` | OpenAI 兼容 / Anthropic Provider 与可靠性层 | `jessica-core`、`jessica-observability` | `reqwest`、`tokio` |
| `jessica-tools` | 原生工具与 WASM 工具适配 | `jessica-core`、`jessica-sandbox` | `tokio` |
| `jessica-memory` | 事件溯源、trace 存储、分层记忆、技能库 | `jessica-core` | `rusqlite`、`sha2`、`tokio` |
| `jessica-engine` | 受治理 turn 装配、ports、journal/pump、acceptance、resume、replay | `jessica-core`、`jessica-runtime`、`jessica-harness`、`jessica-memory`、`jessica-observability` | `tokio`、`tokio-util`、`thiserror`、`sha2`、`async-trait` |
| `jessica-config` | 纯配置 schema、TOML 解析、校验、热加载 | 无 | `serde`、`serde_json`、`toml`、`tokio`、`thiserror` |
| `jessica-observability` | 中性日志与运行指标原语（MetricsRegistry、快照、格式化、脱敏、有界 sink） | 无 | `tracing`、`tracing-subscriber`、`serde`、`serde_json`、`thiserror` |
| `jessica-mcp` | MCP stdio 客户端、工具发现与调用 | `jessica-core`、`jessica-observability` | `tokio`、`serde`、`thiserror` |
| `jessica-evidence` | trace 证据审计、verifier、replay、digest、bundle、signature、lifecycle | `jessica-core`、`jessica-memory`、`jessica-engine`、`jessica-runtime` | `serde`、`sha2`、`ed25519-dalek`、`getrandom`、`tokio` |
| `jessica-app` | 运行时装配、engine ports、工具目录、记忆/技能/委派适配、config map | `jessica-core`、`jessica-config`、`jessica-engine`、`jessica-runtime`、`jessica-harness`、`jessica-providers`、`jessica-tools`、`jessica-memory`、`jessica-observability` | `tokio`、`async-trait`、`thiserror`、`tracing` |
| `jessica-acp` | ACP v1 服务、会话、持久化索引、事件投影、客户端终端 | `jessica-core`、`jessica-engine`、`jessica-runtime`、`jessica-tools`、`jessica-mcp`、`jessica-app`、`jessica-observability` | `agent-client-protocol`、`tokio`、`serde_json`、`thiserror` |
| `jessica-cli` | 薄命令行适配器：参数解析、模式分发、输出渲染、进程信号 | `jessica-core`、`jessica-engine`、`jessica-memory`、`jessica-config`、`jessica-evidence`、`jessica-app`、`jessica-acp`、`jessica-observability` | `tokio`、`serde_json`、`sha2`、`thiserror` |
| `xtask` | 开发/CI 依赖边界检查工具（不发布） | 无 | `serde`、`serde_json`、`toml`、`thiserror` |

依赖规则：

- 任何内部依赖只能指向更低层，禁止反向或循环依赖。
- `jessica-core` 不依赖任何内部 crate，也不引入 wasmtime、SQLite、HTTP 客户端或 ACP。
- `jessica-runtime`、`jessica-sandbox` 只依赖 `jessica-core`；`jessica-harness`、`jessica-providers`、`jessica-mcp` 可额外依赖中性的 `jessica-observability` 指标原语。
- `libc` 仅 `jessica-harness` 的隔离模块直接依赖，用于 Linux 进程组、rlimits 和 `no_new_privs`；其他 workspace crate 不得直接依赖它。
- `jessica-tools` 自 Task 3.3 起可依赖 `jessica-sandbox`。
- `jessica-engine` 只依赖 `jessica-core`、`jessica-runtime`、`jessica-harness`、`jessica-memory` 和 `jessica-observability` 的 metrics 模块；不得依赖 CLI、provider、工具、沙箱实现或日志订阅器。
- `jessica-config` 不依赖 engine/harness/providers/runtime/tools；`jessica-mcp` 不依赖 CLI/app/tools；`jessica-evidence` 不依赖 config/app/ACP/CLI；`jessica-app` 不依赖 ACP/CLI；`jessica-acp` 不依赖 CLI，正常依赖中不直接依赖 config。
- `jessica-cli` 是唯一进程级组合根，但只负责命令解析、模式分发、渲染、信号与装配；CLI 领域能力分别位于 config、MCP、evidence、app 与 ACP 库 crate。
- `jessica-observability` 是不依赖任何领域 crate 的中性叶子 crate；日志部分由组合根启用 `logging` feature 并安装全局 subscriber，库 crate 只发 `tracing` 事件；metrics 部分以显式注入的 `MetricsRegistry` 共享，不使用全局可变单例。
- `architecture.toml` 是内部依赖白名单、受控外部依赖归属与库层打印卫生的唯一策略文件；`xtask check-boundaries` 通过 `cargo metadata --locked` 检查实际依赖图、workspace 依赖继承和 git/通配依赖禁令，并扫描库 crate `src/` 的直接 print 宏，CI 的 `architecture` job 与本地验收命令强制执行。dev-only 内部边单独列在 `[internal.dev_allow]`，运行时依赖不得借用 dev 白名单；CLI 渲染例外必须登记在 `[hygiene.allow_cli_output]`。

这条依赖线不是形式要求，而是为了保证：

1. 沙箱、存储、网络等重能力无法通过核心契约泄漏到上层；
2. `jessica-core` 的公共 API 可以冻结，实现层可以独立演进；
3. 测试可以用纯契约 mock 验证运行时，而不必启动完整进程。

### 3.1 Crate 级依赖图

箭头方向表示依赖方向：实线为内部依赖，虚线为外部重依赖。

```mermaid
graph TD
    subgraph Contract[契约层]
        CORE["jessica-core<br/>冻结契约 / 公共类型<br/>无内部依赖"]
    end

    subgraph Impl[实现层]
        RT["jessica-runtime<br/>AgentLoop / recovery / delegation"]
        HARNESS["jessica-harness<br/>guards / policy / sensors / skills / supervisor"]
        PROV["jessica-providers<br/>OpenAI / Anthropic / reliability"]
        MEM["jessica-memory<br/>EventStore / Trace / Memory / Skills"]
        SANDBOX["jessica-sandbox<br/>wasmtime / WASI"]
        TOOLS["jessica-tools<br/>native tools / WASM adapter"]
        ENGINE["jessica-engine<br/>governed turn / ports / journal / pump"]
        CFG["jessica-config<br/>schema / validation / hot reload"]
        MCP["jessica-mcp<br/>stdio client / tool discovery"]
        EVID["jessica-evidence<br/>verify / replay / digest / bundle / sign"]
    end

    APP["jessica-app<br/>runtime assembly / engine ports / tool catalog"]
    ACP["jessica-acp<br/>ACP server / session / store / events / terminal"]
    CLI["jessica-cli<br/>薄适配器 / args / dispatch / render"]

    RT --> CORE
    HARNESS --> CORE
    PROV --> CORE
    MEM --> CORE
    SANDBOX --> CORE
    TOOLS --> CORE
    TOOLS --> SANDBOX
    ENGINE --> CORE
    ENGINE --> RT
    ENGINE --> HARNESS
    ENGINE --> MEM

    MCP --> CORE
    EVID --> CORE
    EVID --> MEM
    EVID --> ENGINE
    EVID --> RT
    APP --> CORE
    APP --> CFG
    APP --> ENGINE
    APP --> RT
    APP --> HARNESS
    APP --> PROV
    APP --> MEM
    APP --> TOOLS
    ACP --> CORE
    ACP --> ENGINE
    ACP --> RT
    ACP --> TOOLS
    ACP --> MCP
    ACP --> APP
    CLI --> CORE
    CLI --> ENGINE
    CLI --> MEM
    CLI --> CFG
    CLI --> EVID
    CLI --> APP
    CLI --> ACP

    EXT0["serde / serde_json<br/>thiserror / async-trait / futures"]:::ext
    EXT1["tokio / tokio-util"]:::ext
    EXT2["reqwest + rustls"]:::ext
    EXT3["rusqlite（bundled）/ sha2"]:::ext
    EXT4["wasmtime / wasmtime-wasi"]:::ext
    EXT5["agent-client-protocol / toml"]:::ext

    CORE -.-> EXT0
    RT -.-> EXT1
    HARNESS -.-> EXT1
    PROV -.-> EXT1
    PROV -.-> EXT2
    MEM -.-> EXT3
    SANDBOX -.-> EXT4
    TOOLS -.-> EXT1
    ENGINE -.-> EXT0
    ENGINE -.-> EXT1
    ENGINE -.-> EXT3
    CLI -.-> EXT1
    CLI -.-> EXT5

    classDef ext fill:#f4f4f4,stroke:#999,stroke-dasharray:4 3,color:#333
```

图中三条关键性质：

- `jessica-core` 只依赖轻量契约与序列化库，不接触 wasmtime、SQLite、HTTP 或 ACP。
- 实现层内部边只有 `jessica-tools → jessica-sandbox`，以及 `jessica-engine` 对 runtime/harness/memory 的受控依赖。
- `jessica-engine` 是唯一受治理 turn 装配点；`jessica-app` 承担应用装配，`jessica-cli` 只做薄适配、渲染与进程退出。

### 3.3 CLI 领域能力库化（ADR-0004）

P1 将 `jessica-cli` 中的领域能力与呈现逻辑分离：

- `jessica-config`：配置 schema、TOML 解析、校验、热加载；不依赖 engine/provider/tools。
- `jessica-mcp`：stdio MCP 客户端、分页工具发现、内容受限错误；以中性 `McpToolDescriptor` 暴露工具。
- `jessica-evidence`：trace verify/replay/digest/audit/manifest/sign/bundle/lifecycle；库层不解析 CLI 参数、不调用 `process::exit`。
- `jessica-app`：`RuntimeAssembly` / `RuntimeManager`、engine ports、工具目录、memory/skills/delegation 装配和配置转换。
- `jessica-acp`：ACP v1 服务、会话、持久化索引、事件投影、MCP/终端适配；通过 `AcpOptions` 与 `RuntimeManager` 接收宿主能力。
- `jessica-cli`：薄壳，保留 `main`、`args`、`dispatch`、`repl`、`data_lifecycle`、`policy_command`、信号与终端呈现。

```text
jessica-core
  ├── jessica-config (pure; no engine/provider/tools)
  ├── jessica-mcp (core only)
  ├── jessica-evidence (core + memory + engine + runtime)
  ├── jessica-app (core + config + engine + runtime + harness + providers + tools + memory)
  ├── jessica-acp (core + engine + runtime + tools + mcp + app)
  └── jessica-cli (thin adapter over the libraries above)
```

应用与库 crate 的边界由根目录 `architecture.toml` 固定，并由 `cargo run -p xtask -- check-boundaries --locked` 通过 `cargo metadata` 检查；`jessica-cli` 不再直接依赖 `agent-client-protocol`、`toml`、`ed25519-dalek` 或 `getrandom`。

### 3.4 可观测性边界（ADR-0005）

- `jessica-config` 定义可选的 `[logging]` 与 `[metrics]` schema；`jessica-observability` 提供中性的 `LogSettings` / `MetricsSettings`，`jessica-cli/src/{logging,metrics}.rs` 负责配置映射、日志初始化和指标文件导出。
- `jessica-observability` 的 `logging` feature 提供 subscriber、pretty/JSON 格式、stderr/file/ring sink、脱敏与 ring buffer；`jessica-cli` 在加载配置后安装一次全局 subscriber。
- 库 crate 不初始化全局 subscriber、不写 stdout；`xtask` 强制检查库层 print 宏，仅 `architecture.toml` 显式登记的 `jessica-evidence` CLI trace 渲染文件例外。`jessica-acp` 保持协议库无副作用，ACP 入口拒绝 `ring` sink、只允许 stderr/file。CLI 的 console、交互审批提示和 resume 提示均由 `jessica-cli` 注入或渲染。
- `logging.level` 与 `logging.filter`（tracing target 前缀指令，如 `jessica_acp=debug`）可热重载；`format`、`sink`、`file`、`ring_capacity`、`redact`、`file_max_bytes` 启动期固定，变更会拒绝整份配置重载。
- 脱敏覆盖敏感字段名、bearer 凭据、敏感 key/value 赋值和 URL userinfo；默认不记录 prompt、工具参数和环境变量。
- `jessica-observability::metrics` 提供注入式 `MetricsRegistry`、Counter、Gauge、固定桶 Histogram 和确定性 JSON 快照（schema_version = 1）；标签限制为静态低基数维度并校验数量/长度，禁止 session id、prompt、原始错误文本和路径作为标签。
- `RuntimeManager` / `RuntimeAssembly` 持有 registry 并暴露 `metrics_snapshot()`；journal（含 `jessica_journal_commit_batch_size`）、ACP 会话/prompt、skills、MCP、provider、命令/sensor/acceptance 通过显式句柄记录首批指标。`EngineBuilder::metrics` 是只增不改的注入入口，不改变 A 级 turn 契约。
- `[metrics] export = "none" | "file"` 控制 CLI 可选 JSON 文件导出；`file` 模式周期原子写入并在退出时写最终快照，路径相对工作区解析。`[metrics]` 为启动期配置，变更会拒绝重载；ACP 协议不新增消息、不写 stdout。

### 3.5 依赖与供应链审计（ADR-0005）

- 根目录 `deny.toml` 是依赖审计策略：advisories 拒绝漏洞、unsound、unmaintained 和 yanked 版本；licenses 使用人工复核的宽松许可证 allowlist；bans 禁止外部通配依赖、未经复核的重复版本和指定禁用 crate；sources 只允许 crates.io。
- 所有 workspace 内部 crate 显式标记 `publish = false`；`licenses.private.ignore = true` 只豁免内部 crate，不豁免第三方依赖。`allow-wildcard-paths = true` 只允许内部 path 依赖，不放开外部版本通配。
- 2026-12-30 基线审计已将 wasmtime 系列升级到 50.0.5、serde 1.0.230、serde_json 1.0.157、pin-project-lite 0.2.19、url 2.5.9、curve25519-dalek 4.1.4，当前没有 advisory ignore；`bans.skip` 仅保留 9 个经复核的上游重复版本基线，每条带 owner 和复核日期。
- CI 的 `audit` job 下载固定版本 `cargo-deny` 0.22.3 二进制、校验 SHA-256 后执行 `cargo deny --locked check all --show-stats`；本地命令为 `cargo deny --locked check all`。
- 新增第三方 crate 或删除/延长基线例外，必须同步修改 `deny.toml`、审批记录和本 ADR 的实施状态。

### 3.6 死代码与公共 API 策略

- 所有内部 crate 均为 `publish = false`；`pub` API 仅服务 workspace 内调用或明确承诺的嵌入契约。没有仓库内调用者的内部 wrapper 应删除或收窄可见性，而不是长期保留。
- `cargo run -p xtask -- check-dead-code-policy --locked` 检查所有 `src/**/*.rs`：任何 `allow(dead_code)` 都必须登记在 `architecture.toml` 的 `[dead_code.allow]` 并附理由；CI `architecture` job 强制执行。
- 以下没有仓库内生产调用者的 `pub` 项被明确保留为库/嵌入/测试 API，不属于死代码：`EngineConfig::with_max_tool_calls`、`GovernanceState::cancel_token`、`GovernanceState::{with_tool_policy, with_legacy_sensitive}`、`EventStore::trace_orphans`、`TraceAuditReport::{is_clean, finding_count}`、`EventStore::data_operation`、`LoggingHandle::ring_buffer`、`MetricsRegistry::series_count`、`WasmInstance::call_i32`、`SkillGuide::with_default_budget`、`EventRegistry::{builtin, validate}` 与 `register_skill_job_event_schemas`。
- `jessica_app::provider::build_provider` 与 `jessica_app::engine_ports::build_sensors` 两个无调用内部 wrapper 已删除；`IsolationPolicy::with_writable_roots` 已接入生产配置映射。
- `EventRegistry` 是宿主/契约测试可选使用的 schema 注册与校验 API，运行时编解码不自动查询它；因此 `EventRegistry::builtin()` 与 `register_skill_job_event_schemas` 的测试使用是契约覆盖，不是死代码。

---

## 4. `jessica-core`：冻结契约层

`jessica-core` 用 `#![deny(missing_docs)]` 约束公共 API。模块划分如下：

| 模块 | 内容 |
| --- | --- |
| `types` | `SessionId`、`Message`、`Role`、`ToolCall`、`ToolResult`、`TokenUsage`、`Budget`、`SessionEndReason`、`PermissionDecision`、`AgentEvent`（旧 v1–v4 兼容层） |
| `event` | `RuntimeEvent`、`DomainEvent`、`EventEnvelope`、`EventAttribution`、`EventKind`、`EventData`、`EventRegistry`、`LegacyMirrorPolicy`、`ReplayRole` |
| `llm` | `LlmProvider`、`LlmEvent`、`LlmError`、流式响应契约 |
| `tool` | `Tool`、`ToolSchema`、`ToolRegistry` |
| `guard` | `Guard`、`GuardContext`、`GuardDecision` |
| `policy` | `Policy`、`PolicyDecision`、默认 `DenyAll` |
| `sensor` | `Sensor`、`SensorContext` |
| `hook` | `Hook` 生命周期观察接口 |
| `acceptance` | `AcceptanceCheck`、`AcceptanceContext`、`AcceptanceResult` |
| `events` | `EventSink`、`EventSinkError` |
| `memory` | `MemoryStore`、`MemoryEntry`、`MemoryError` |
| `trace` | `TurnId`、`TraceEvent`、`TracePayload`、schema 版本常量 |

### 4.1 核心 Trait 的行为边界

- `LlmProvider::stream_chat` 返回 `BoxStream<LlmEvent>`；实现负责网络和流式解析，运行时只消费文本增量、工具调用请求、用量和错误。
- `Tool` 同时支持按参数执行和 `execute_with_call`；AgentLoop 负责给结果盖上原始 tool call id，避免工具实现伪造关联。
- `Guard` 是纯判定函数：不调用模型、不做 I/O、不读墙钟。有状态 Guard（如 stuck detection）由宿主按会话/轮次构造。
- `Policy` 只有 allow/deny 两态；三态策略（deny/ask/allow）由 engine 的 `PolicyV2` 在工具执行前执行，CLI 的 `policy simulate` 复用同一 engine 实现做只读 dry-run；两者都不进入 `jessica-core` 契约。
- `Sensor` 在工具结果产生后运行；`Hook` 在生命周期节点运行。两者都是扩展点，不决定内核循环结构。
- `EventSink` 位于广播之前：生产者必须先 `emit` 成功，再广播事件；sink 失败必须终止本轮，而不是静默丢事件。

### 4.2 分层事件模型（ADR-0003）

事件系统分为两层，避免一个巨型枚举同时承担运行时状态机与所有领域审计语义：

1. **封闭运行时事件 `RuntimeEvent`**：只包含驱动 AgentLoop、恢复和确定性回放的状态机事实：`SessionStarted`、`RoundStarted`、`ModelDelta`、`RoundFinished`、`ToolCallStarted`、`ToolCallFinished`、`Error`、`SessionEnded`。该枚举可穷尽匹配，serde tag 为 `type`，是 A 级冻结契约。
2. **开放领域事件 `EventEnvelope` / `DomainEvent`**：治理、验收、上下文、委派、技能等使用稳定 `kind`（`governance.policy.denied`、`context.compressed`、`delegation.child.started`、`skill.job.enqueued` 等）和独立 `version`。`EventAttribution` 显式记录 `Turn` / `Attempt` / `Child` / `Work` 归属；`EventData` 定义强类型载荷、legacy mirror 策略与 replay 角色。`EventRegistry` 是面向宿主与契约测试的**可选** schema 注册/校验 API；运行时编解码直接使用 `EventData` 的静态 `kind`/`version`，不会自动查询 registry。

`AgentEvent` 仅作为旧 v1–v4 trace 与运行时广播的兼容解码/发射层保留。新领域能力不得向 `AgentEvent` 增加变体；既有治理、验收、上下文、委派变体已 deprecated。旧事件通过唯一兼容适配层映射到 `DomainEvent`，读取路径可无重写地读取 v1–v4 证据。

事件必须可序列化，因为事件存储会逐字节保存其 JSON 表示。`SessionStarted` 携带 bootstrap messages；这是恢复与回放能够重建完整对话的原因之一。

`SessionEndReason` 固定为 `Completed`、`Cancelled`、`BudgetExceeded`、`AcceptanceFailed`、`Error`。运行时只返回终止原因，不返回完整对话；完整对话由事件流重建。

---

## 5. `jessica-runtime`：确定性 Agent 循环

### 5.1 AgentLoop 的职责

`AgentLoop` 持有：

- `Arc<dyn LlmProvider>`
- `Arc<ToolRegistry>`
- `Budget`
- `broadcast::Sender<AgentEvent>`
- 可选 `EventSink`

它不持有配置、不读环境变量、不打开数据库、不知道 UI、不执行策略。所有治理都在外层。

一次正常会话的事件顺序：

```text
SessionStarted
  RoundStarted
  ModelDelta*
  RoundFinished
  ToolCallStarted* → ToolCallFinished*   （该轮请求的工具，逐批执行）
  RoundStarted
  ...
SessionEnded
```

若发生预算或错误，终止事件之前会先出现 `BudgetExceeded` 或 `Error`。

关键行为：

- **先完成模型轮次，再执行工具**：`RoundFinished` 在工具执行前发出，保证即使工具被中断，token 用量也不会丢失。
- **未知工具不 panic**：返回失败的 `ToolResult`，模型可以自行纠正。
- **取消协作式**：等待模型和等待工具时都检查 `CancellationToken`。
- **最大轮次**：预算耗尽时停止循环并给出 `BudgetExceeded`。
- **事件落盘优先**：配置了 sink 时，每个事件先交给 sink，成功后才广播；sink 失败会停止整轮。
- **结构化计数**：`run_with_transcript` 返回 `rounds`、`tool_calls`、`tool_errors`、`first_tool_error`、`error`、`tool_call_limit_hit` 等，验收和技能信号不依赖模型文本。

### 5.2 恢复（resume）

`recover_session` 是对 `RecordedEvent` 的纯 reducer：

- 不重新调用模型，不重新执行工具；
- 从 bootstrap messages 和事件流重建消息、已完成轮数和终止原因；
- 只接受稳定检查点：模型轮次中间、工具调用与结果之间都不允许恢复，避免猜测缺失工作；
- v2 事件流使用显式 `RoundStarted`；只有 v1 流才退回文本/工具启发式计数；
- `AgentLoop::resume` 从检查点继续，并扣除已经使用的轮次预算。

因此 `--resume` 是“继续未完成的工作”，不是“重放并重新产生副作用”。

### 5.3 委派契约

`jessica-runtime` 同时定义单层子 Agent 的结构边界：

- `ParentCapabilities`：父会话的 allowlist 与原生工具集合。
- `narrow_tools`：请求必须是父工具集合的子集；结果只保留原生工具，并始终移除 `delegate_task`，因此不能嵌套委派。
- `AgentChildExecutor`：每次委派重建工具注册表和子对话；子 Agent 是裸 `AgentLoop`，没有 harness、记忆、技能、传感器或验收。
- `DelegateTaskTool`：把子 Agent 结果渲染为父模型可见的 JSON 结果。
- 子 Agent 共享父 provider 和父 token budget；子调用可以触发父轮次取消。
- 子事件可选送入 `ChildEventSink` 作为 trace 证据，但不会写入父会话的 legacy 事件流。

WASM 工具不会传给子 Agent：v1 没有隔离的子 WASM 实例，共享 guest 状态会破坏隔离性。

---

## 6. `jessica-harness`：治理与中间件

Harness 不接管 AgentLoop，而是在同一事件流旁边提供确定性检查点。

### 6.1 Harness 组成

`Harness` 持有：

- `Vec<Arc<dyn Hook>>`
- `Vec<Arc<dyn Guard>>`
- `Arc<dyn Policy>`（默认 `DenyAll`）
- `SensorPipeline`
- 事件广播通道

提供：

- `check_guards`：按注册顺序返回第一个超限事件；
- `authorize_tool_call`：返回 allow 或结构化的 `PolicyDenied`；
- `run_sensors`：工具结果后按顺序运行全部 Sensor；
- `run` / `run_with_output`：在 AgentLoop 运行期间按顺序调用 Hook，并保留运行结果；Guard、Policy 和 Sensor 是调用方在明确检查点触发的，不由 `run` 隐式轮询。

engine 与 CLI 当前都以空 hooks 构造 Harness；Hook 是保留的扩展点，不是现有治理链的必需环节。

P0 之后，`check_guards` 只由 engine 的同步 `PreToolGate` 在工具执行前调用，**不再由 `EventPump` 调用**。EventPump 只负责投影、渲染和协议输出；sensor 由独立 worker 运行。

### 6.2 四类 Guard

| Guard | 判定依据 | 超限结果 |
| --- | --- | --- |
| `TokenBudgetGuard` | 累计 prompt + completion tokens | `BudgetKind::TokenLimit` |
| `ToolTimeoutGuard` | 工具实测耗时 | `BudgetKind::ToolTimeout` |
| `StuckDetectionGuard` | 连续无进展轮次（输出未变化且没有新的工具名/参数） | `BudgetKind::Stuck` |
| `ResultSizeGuard` | 工具结果字节数 | `BudgetKind::ResultSize` |

Guard 的顺序是确定性的；多个条件同时满足时，第一个注册的 Guard 获胜，避免“哪个计时器先到”造成不确定结果。

### 6.3 策略与传感器

- `AllowlistPolicy` 是默认策略：未显式列出的工具一律拒绝；空 allowlist 等价于 deny all。
- `CommandSensor` 在每次工具结果后运行宿主命令，受 supervisor 的环境、超时和输出上限约束。
- 传感器失败不会跳过后续传感器；报告保留每个传感器的结果和顺序。

### 6.4 验收

`AcceptanceRunner` 负责验收重试编排：

- 每轮尝试复用累计对话；
- 验收失败时注入 `AcceptanceFailed` 反馈；
- 重试次数由配置限定；
- engine 每次尝试创建新的 session id，但共享同一个 `TurnId`；
- 最终终止原因由验收编排决定，预算 trip 可以覆盖运行时的 `Completed`。

`CommandAcceptanceCheck` 通过 supervisor 执行验收命令，不继承凭据环境。

### 6.5 执行 supervisor

`jessica-harness::supervisor` 统一约束所有宿主命令：

- 子进程从空环境开始，只继承默认白名单 `PATH`、`HOME`、`LANG`、`TERM`、`TMPDIR`；
- 配置只能追加变量，不能移除默认变量；
- 凭据相关变量（Provider key、云凭据、SCM token、SSH、动态链接器注入变量等）在加载和执行两处都被过滤；
- 一个总 deadline 覆盖 spawn、读管道、等待退出；
- stdout / stderr 分别限制字节数，超限截断并记录原始长度；
- `process` 模式保持兼容行为，只用 `kill_on_drop` 杀直接子进程，明确不是安全沙箱；
- `isolated` 模式在 Linux 上为每个命令创建独立 session/进程组，设置 `RLIMIT_CPU`、`RLIMIT_AS`、`RLIMIT_FSIZE`、`RLIMIT_NOFILE`、`RLIMIT_NPROC`、`RLIMIT_CORE = 0`、`PR_SET_NO_NEW_PRIVS` 与 parent-death signal；
- Landlock 文件系统边界使 `/usr`、`/bin`、`/sbin`、`/lib*`、`/etc`、`/opt`、`/dev`、`/sys` 只读；工作目录、配置的 `writable_roots` 和专用 0700 `TMPDIR` 可写，`$HOME` 与凭据目录拒绝访问，`/proc` 仅开放受监督进程自身；
- 默认 `network = false` 同时使用 Landlock ABI 4 TCP bind/connect 拒绝和仅拦截 `socket(AF_INET/AF_INET6)` 的窄 seccomp 过滤器；`network = true` 显式放开，默认模式要求 Landlock ABI 4 + seccomp，`network = true` 要求 Landlock ABI 3+；
- 超时、取消、drop 或正常结束后，对残留进程组执行 `SIGTERM` → 宽限期 → `SIGKILL`，避免后台孙进程逃逸；
- 运行装配与每次命令启动前执行能力预检；平台或内核不支持时返回结构化 `IsolationUnavailable`，绝不静默降级为 `process`。

`bash`、`exec`、git 工具、`CommandSensor`、`CommandAcceptanceCheck` 和 delegation child 都通过同一个 `CommandRunner` / `IsolationPolicy` 执行。`isolated` 模式不允许外部 ACP 终端后端绕过 Jessica 的 OS 边界；`tools.bash.sandbox = "isolated"` 只能收紧而不能放宽共享 `[command_isolation]`。隔离模式通过结构化 `tracing` 字段和 `jessica_sandbox_denials_total` 指标旁路观测，不修改 A 级 trace schema。

---

## 7. `jessica-engine`：受治理 turn 运行时与 CLI/ACP 适配器

`jessica-engine` 是唯一拥有完整受治理 turn 的层。它只依赖 `jessica-core`、`jessica-runtime`、`jessica-harness`、`jessica-memory` 与中性指标原语 `jessica-observability`，通过 ports 接收宿主资源；CLI 与 ACP 都是它的适配器。Task E5（2026-11-28）冻结了它的公共 API。

### 7.1 角色与入口

| 入口 | 边界 |
| --- | --- |
| `Engine::run_turn_request` | 完整 turn：固定初始消息顺序、memory/skill 各 recall 一次、acceptance 重试、每 attempt 独立 session、外层 session、budget reason 覆盖、fail-open 完成后处理 |
| `Engine::resume_turn` | 从持久事件重建 checkpoint；不重放已完成工作；已有终止事件直接返回记录原因 |
| `Engine::run_turn` | 只绑定 `TraceStore` 的简化入口，不包含 acceptance/memory/skills/delegation/resume |

`TurnRequest` 字段私有，只能经 `with_*` 构造；`EngineBuilder` 只接受命名端口，没有预装配 `Harness`/`ToolRegistry` 的后门。`EngineConfig` 承载预算、policy、approval、acceptance、delegation、result、catalog 与 trace 决策；engine 不解析 TOML、不构造 provider/WASM/MCP。

### 7.2 公共端口

| 端口 | 宿主职责 |
| --- | --- |
| `ToolProvider` | 返回本轮初始 `ToolCatalog`（native / WASM / MCP） |
| `ToolPermissionGate` | 审批（终端、ACP 或自动允许） |
| `MemoryPort` / `SkillPort` | recall 与完成后钩子 |
| `EventJournal` / `SessionStore` | 生产者侧持久化与 resume 加载 |
| `TraceStore` | `run_turn` 简化路径的 trace sink |
| `SystemPromptSource` / `IdSource` | system prompt 与 turn/session 标识 |
| `PumpConsole` / `TurnObserver` | 终端渲染与协议事件 |
| `ToolResultManager` / `AcceptanceCheck` | 大结果管理与外部验收 |
| `ChildToolFactory` | 委派子工具实现 |

engine 不依赖终端、ACP、TOML、HTTP 或 wasmtime；这些留在适配器。

### 7.3 一轮的组装顺序

engine 的 `build_turn_setup` 按以下顺序装配（CLI 不再保有这些步骤）：

1. **Guards**：token、tool timeout、stuck、result size。
2. **Policy**：`AllowlistPolicy` + engine `PolicyV2`（规则来自宿主配置）。
3. **审批门**：ACP 协议门或 CLI 终端门。
4. **Sensors**：可选的命令传感器。
5. **Harness**：装配 guards、policy、sensors，取得事件广播通道。
6. **TurnJournal**：生产者侧持久化 sink，绑定本轮取消 token。
7. **GovernanceState**：把预算、事件和取消状态绑在一起；所有治理事件先进入 journal。
8. **TokenCountingProvider**：包住 provider，观察 usage 并扣预算。
9. **基础 ToolCatalog**：native + 进程级 WASM + 会话级 MCP；engine 在 provider 返回后立即按 `EngineConfig::catalog_profile` 过滤，CLI 只上报 `not in tools.profile` 的 hidden reason。
10. **子 Agent 执行器**：过滤后的父 catalog 原生工具集合作为 narrowing 依据，因此 profile 排除的工具不会成为子工具。
11. **最终 catalog**：加入 `delegate_task`（若启用）后检查暴露预算；预算只统计 profile ∩ allowlist 的条目。
12. **GovernedTool 注册表**：只包装最终暴露的工具。
13. **AgentLoop**：绑定 counting provider、registry、budget、events、journal sink 和同步 `PreToolGate`；guard 在模型轮次结束后、任何工具执行前同步求值。
14. **EventPump**：从 harness 广播通道消费事件，做 transcript 投影、渲染和协议输出；工具结果送入独立有界 sensor worker。EventPump 不检查 guard，也不阻塞在 sensor 上。

初始对话顺序固定为：

```text
system prompt
可选 memory guide
可选 skill guide
history（恢复或 REPL 上下文）
user input
```

记忆和技能各自只 recall 一次；guide 失败只省略该消息，不改变轮次结果。

#### 7.3.1 单轮对象装配依赖图

箭头方向表示构造期持有/依赖；虚线表示运行期交互。`Engine` 持有端口与不可变配置，`build_turn_setup` 组装单轮对象；CLI 只持有进程级资源并实现端口。

```mermaid
graph LR
    subgraph ProviderChain[Provider 装饰链]
        BASE["OpenAiProvider /<br/>AnthropicProvider"]
        REL["ReliableProvider<br/>retry / timeout / circuit / rate limit"]
        TCP["TokenCountingProvider<br/>usage → token budget / cancel"]
        TCP --> REL --> BASE
    end

    subgraph ToolChain[工具装饰链]
        NATIVE["native tools"]
        WASM["WasmTool"]
        MCP["MCP tools"]
        DEL["DelegateTaskTool"]
        GOV["GovernedTool<br/>args / policy / approval / timeout / result"]
        GOV --> NATIVE
        GOV --> WASM
        GOV --> MCP
        GOV --> DEL
    end

    LOOP["AgentLoop<br/>provider + registry + budget + events + sink<br/>+ synchronous PreToolGate"]
    REG["ToolRegistry<br/>只含已暴露且已包装的工具"]
    GATE["PreToolGate<br/>round guards → reserve trip / stop"]
    J["TurnJournal<br/>有界队列 1024"]
    DB[("SQLite<br/>legacy events + trace + chain")]
    PUMP["EventPump<br/>transcript projection / render / protocol"]
    SW["Sensor worker<br/>bounded queue / serial order"]
    H["Harness<br/>guards / allowlist policy / sensors"]
    GS["GovernanceState<br/>tokens / tripped / cancel"]

    LOOP --> TCP
    LOOP --> REG
    REG --> GOV
    LOOP --> GATE
    GATE --> H
    GATE -.->|"reserve trip"| GS
    LOOP --> J
    J --> DB
    PUMP --> SW
    SW --> H
    PUMP -.->|"read trip state for render override"| GS
    LOOP -.->|"broadcast"| PUMP
    GS -.->|"trip → cancel"| LOOP

    ENG["Engine / build_turn_setup"] --> LOOP
    ENG --> PUMP
    ENG --> J
    ENG --> TCP
    ENG --> GOV
    ENG --> H
    ENG --> GS

    style ProviderChain fill:#fafafa,stroke:#bbb
    style ToolChain fill:#fafafa,stroke:#bbb
```

读图要点：

- 内核只看到 `Arc<dyn LlmProvider>` 和 `Arc<dyn Tool>`；计数、重试和治理都在装饰链上。
- `TokenCountingProvider` 在 provider 侧执行 token 预算；`GovernedTool` 在工具侧执行策略、审批、超时和结果边界。
- `TurnJournal` 同时是 `AgentLoop` 和 `GovernanceState` 的 sink，因此治理事件也进入同一 trace。
- `PreToolGate` 是控制面：在工具执行前同步求值 guard，命中后预留唯一 trip 并阻止整轮工具。`EventPump` 是观察面：只做投影、渲染、协议输出和 sensor 投递，不决定工具是否执行。

#### 7.3.2 单轮时序图

以配置了 acceptance 的普通 CLI/ACP 轮次为例；未配置 acceptance 时只执行一次 attempt。

```mermaid
sequenceDiagram
    autonumber
    actor U as 用户 / ACP Client
    participant E as Engine
    participant MS as Memory / Skills
    participant J as TurnJournal
    participant DB as SQLite
    participant P as TokenCountingProvider
    participant L as AgentLoop
    participant GATE as PreToolGate
    participant EP as EventPump
    participant SW as Sensor worker
    participant H as Harness
    participant GS as GovernanceState
    participant G as GovernedTool
    participant AR as AcceptanceRunner

    U->>E: run_turn_request(input)
    E->>E: config_snapshot() 整轮唯一快照
    E->>E: build_turn_setup(...)
    Note over E,L: guards → policy/v2 → approval → sensors<br/>cancel token → journal → counting provider<br/>catalog → registry → agent + PreToolGate → pump
    E->>MS: recall memory / skills 各一次
    MS-->>E: 可选 guide，失败则省略

    E->>J: begin_turn(turn_id, initial, first_session)
    J->>DB: turn_started
    J-->>E: ack
    alt cancel 已触发
        E->>J: close_empty_turn
        E-->>U: Cancelled
    end

    loop acceptance attempts（同一 turn_id，每次新 session_id）
        E->>J: record_session_start + begin_attempt
        J->>DB: bootstrap messages
        J-->>E: ack
        E->>EP: register(session_id, messages)
        E->>H: run_with_output(agent.run_with_transcript(...))
        H->>L: 驱动循环

        L->>J: SessionStarted
        J-->>L: enqueue ack
        L->>EP: broadcast(SessionStarted)

        loop 每个 model round
            L->>J: RoundStarted
            J-->>L: enqueue ack
            L->>EP: broadcast(RoundStarted)
            L->>P: stream_chat(messages, tool_schemas)
            loop 流式事件
                P-->>L: TextDelta / ToolCallRequested
                L->>J: ModelDelta
                J-->>L: enqueue ack
                L->>EP: broadcast(ModelDelta)
            end
            P->>GS: Done.usage → charge_tokens
            alt token 超限
                GS->>J: BudgetExceeded
                GS->>EP: broadcast(BudgetExceeded)
                GS->>L: cancel()
            end
            P-->>L: Done
            L->>J: RoundFinished
            J-->>L: enqueue ack
            L->>EP: broadcast(RoundFinished)

            L->>GATE: check(round, output, tool_calls)
            alt guard 超限
                GATE-->>L: Stop(BudgetExceeded)
                L->>J: BudgetExceeded
                J-->>L: enqueue ack
                L->>EP: broadcast(BudgetExceeded)
                L->>J: SessionEnded(BudgetExceeded)
                J-->>L: enqueue ack
                L->>EP: broadcast(SessionEnded)
            else guard 允许
                loop 每个 tool call
                    L->>J: ToolCallStarted
                    J-->>L: enqueue ack
                    L->>EP: broadcast(ToolCallStarted)
                    L->>G: execute_with_call(call)
                    G->>H: authorize_tool_call (AllowlistPolicy)
                    G->>G: PolicyV2 deny / ask / allow / legacy
                    opt ask 或敏感工具
                        G->>U: 审批摘要（经终端门或 ACP 门）
                        U-->>G: allow_once / reject_once
                    end
                    G->>G: timeout(execute)
                    G->>G: 执行 native / WASM / MCP / delegate
                    G->>G: ResultManager → ResultSizeGuard
                    G-->>L: ToolResult
                    L->>J: ToolCallFinished
                    J-->>L: enqueue ack
                    L->>EP: broadcast(ToolCallFinished)
                    EP->>SW: enqueue(call, result)
                end
            end
        end

        L->>J: SessionEnded
        L-->>E: TranscriptRun（权威结果）
        E->>EP: wait_for(session_id)（仅观察刷新，不取权威 transcript）
        EP-->>E: observation status / lagged
        Note over E,J: sink/队列失败时 AgentLoop 不广播 SessionEnded<br/>engine 通过 failure_signal 提前失败

        opt 配置了 acceptance
            E->>AR: supervisor 执行验收命令（空环境）
            AR-->>E: pass / fail
            alt fail 且仍有重试
                AR->>J: AcceptanceFailed，下一 attempt
            else pass 或重试耗尽
                AR-->>E: AcceptanceOutcome
            end
        end
    end

    opt 验收编排或预算 trip
        E->>J: record_outer_session(final_reason)
        E->>EP: outer SessionStarted + SessionEnded
    end

    E->>J: finish_turn(reason)
    J->>DB: 排空队列并提交 turn_ended（此前每条事件 legacy + trace 同事务）
    J-->>E: ack —— 轮次成功边界

    alt 持久化失败
        E->>J: flush()（不写 turn_ended）
        E-->>U: TraceIncomplete
    else Completed 且未 trip
        E->>MS: record memory + enqueue skill job（fail-open）
        E-->>U: TurnOutcome(reason, messages, lagged)
    end
```

读图要点：

- 所有事件先进入 `TurnJournal` 的有界队列（满则背压），再广播；单事件 sink 只确认入队，writer 按批次提交，`finish_turn` 的 ack 才是轮次成功边界。
- `Finish` 将 `turn_ended` 与最后待提交事件放在同一事务；`Flush` 只刷新已捕获尾部而不写 `turn_ended`。
- acceptance 的所有 attempt 共享同一个 `turn_id`，每个 attempt 拥有自己的 `session_id`；acceptance 使用 runtime 返回的 `TranscriptRun`，不依赖 pump snapshot。
- guard 在 `PreToolGate` 中同步求值，命中时整轮工具都不执行；EventPump 不参与控制决策。
- sensor 进入独立有界 worker；pump 不等待 sensor，慢 sensor 不会导致广播 lag。
- sink 或 writer 失败时不写 `turn_ended`，调用方看到 `TraceIncomplete`；单纯的观察滞后只设置 `TurnOutcome::lagged`。

### 7.4 单次工具调用的治理顺序

`GovernedTool` 在真正执行工具前按以下顺序检查：

```text
1. max_args_bytes 预检
2. Harness AllowlistPolicy.authorize_tool_call
3. PolicyV2（deny / ask / allow / legacy）
4. 审批门（ask 或 legacy sensitive）
5. tokio::time::timeout(tool_timeout, execute_with_call)
6. Engine ResultManager（大结果落 artifact，返回有界预览；`read_artifact` 自身结果绕过）
7. ResultSizeGuard 最终兜底
```

要点：

- 参数大小检查发生在 policy、审批和执行之前；
- 等待用户审批的时间**不计入**工具超时；
- 策略拒绝不取消会话，模型收到错误结果后可以调整；
- 审批拒绝、取消、超时、传输失败都不会执行工具；
- `approval.mode = "allow"` 仍会先写入 `PermissionDecided { Allow }` 事件；该事件无法持久化时，调用不执行；
- 超时同时由外层 timer 和 `ToolTimeoutGuard` 判定，避免两个计时器竞争导致不确定结果。

### 7.5 事件泵与生产者侧 journal

事件有两条并行路径：

```text
生产者 ──► PreToolGate（同步 guard 决策，控制工具是否执行）
   │
   ├────► EventSink / TurnJournal ──► SQLite（legacy + trace + chain）
   │
   └────► broadcast ──► EventPump（投影 / 渲染 / 协议）
                              │
                              └──► bounded queue ──► Sensor worker
```

- `TurnJournal` 位于生产者路径，而不是有损广播之后。
- 队列按事件数和估算字节数双预算有界：1024 个数据槽位 + 4 个控制保留槽位，总字节预算 8 MiB（其中 256 KiB 保留给控制/终态事件）；满队列施加背压，不丢已接受事件。
- 单个 writer task 将连续的 `Trace` / `TraceBatch` 聚合成批次（默认上限 128 条、512 KiB 估算字节、2ms linger），通过 `EventJournal::record_traced_batch` 在一个 SQLite 事务中提交 legacy mirror、trace 条目与哈希链。
- `SessionStart`、带 ack 的 Trace、`Flush`、`Finish` 和 `Shutdown` 是屏障；`Finish` 将 `turn_ended` 放入同一最终批次，提交成功后才回复 ack。
- 一个成功轮次只有在 writer 提交了全部排队事件和终止 `turn_ended` 后才报告成功。
- 持久化关闭时 journal 是惰性的，运行时回到普通广播行为。
- 生产者事件、writer 或 `turn_ended` 失败后不再启动新 attempt，也不写 `turn_ended`；调用方看到 `TraceIncomplete`。
- 广播 lag 只影响观察面：它设置 `TurnOutcome::lagged`，不会写 `Gap` 条目，也不会阻止完整生产者 trace 的 `turn_ended`。
- sensor 队列有界；队列满时记录观察损失并告警，不阻塞事件消费、不改变轮次证据。
- ACP 每 prompt 输出队列有界（1024 条更新 + 8 条控制保留，4 MiB 估算字节）；同步 `UpdateSink` 使用 `try_send`，溢出时取消 prompt 且不提交截断历史，审批和 barrier 使用保留控制容量。

EventPump 负责：

- 从事件流重建用于投影、渲染和公共 `SessionSnapshot` 的对话视图；engine 的 acceptance 与最终结果使用 runtime 返回的 `TranscriptRun`；
- 终端渲染或协议静默输出；
- 向 ACP 的 `UpdateSink` 发布有序事件；
- 把配对后的工具调用/结果投递到独立 sensor worker，自身不等待 sensor；
- 不再检查 guard，也不再调用 `governance.trip`。

### 7.6 完成后的记忆与技能

只有满足以下条件的轮次会触发后处理：

- 终止原因为 `Completed`；
- `GovernanceState` 没有发生预算 trip。

然后：

- 记忆写入：仅由用户输入和最终助手回答构造，不持久化工具输出；失败只告警。
- 技能任务入队：按最终 attempt 的结构化计数判断阈值；入队幂等，不等待蒸馏。

两者都是 fail-open，不改变轮次的终止原因和退出码。

### 7.7 CLI/ACP 适配器

CLI 仍是进程级组合根，但一轮生命周期全部委托 engine。

#### 7.7.1 CLI 模式

| 模式 | 入口 | 是否装配运行时 | 说明 |
| --- | --- | --- | --- |
| 默认 / `--resume` | `Mode::Turn` | 是 | one-shot 或 REPL；`--resume` 继续中断会话 |
| `replay` | `Mode::Replay` | 否 | 调用 `jessica_engine::replay` 离线回放，输出 JSONL |
| `skills` | `Mode::Skills` | 仅技能库 | 列表、激活、停用、查看等 |
| `tools` | `Mode::Tools` | 否 | catalog 检查，不创建 `.jessica` |
| `policy` | `Mode::Policy` | 否 | 对合成调用模拟策略判定，不执行工具 |
| `trace` | `Mode::Trace` | 否 | 只读验证、摘要、导出、离线验证 bundle |
| `config` | `Mode::Config` | 否 | 输出 effective config JSON |
| `acp` | `Mode::Acp` | 是（惰性） | 稳定 ACP v1 stdio 服务 |

只读子命令刻意不初始化 provider、事件库、记忆库、技能库、WASM 或 MCP，避免审计动作改变证据或产生副作用。

#### 7.7.2 启动装配与端口适配

`assemble_runtime` 按固定顺序构造进程级资源：

1. `EventRecorder`（若配置了 `events.path`）；
2. Provider（由 `JESSICA_PROVIDER` 选择 OpenAI 兼容或 Anthropic，可选包一层可靠性层）；
3. WASM 工具（编译一次，跨轮共享）；
4. 分层记忆（fail-open）；
5. 技能库与后台蒸馏 worker（fail-open）；
6. `watch` 配置通道；
7. `CliRuntime`。

`CliRuntime` 持有进程级资源和启动根目录。每轮从 `watch` 通道克隆一个 `Arc<HarnessConfig>` 快照，由 `engine_ports::build_engine` 映射为不可变 `EngineConfig` 并装配一个 `Engine`。REPL、one-shot 与 ACP 都落到 `Engine::run_turn_request`；`--resume` 落到 `Engine::resume_turn`。

适配器实现 `ToolProvider`、`ToolPermissionGate`、`MemoryPort`、`SkillPort`、`SessionStore`、`SystemPromptSource`、`IdSource`、`PumpConsole`、`TurnObserver`、`ToolResultManager`、`ChildToolFactory` 与 `AcceptanceCheck`；终端渲染、ACP 协议、TOML、provider/WASM/MCP 构造都留在 CLI。离线 replay 位于 `jessica_engine::replay`，CLI 子命令只负责加载与输出。

### 7.8 分级冻结与版本策略

冻结按 ADR-0003 分为三级，兼顾内核稳定性与领域演进：

- **A 级（真正冻结）**：`RuntimeEvent` 既有变体与 serde 标签、`EventEnvelope` / `EventAttribution` / `TracePayload` 信封结构、`TraceEvent` 的 turn/attempt/session/parent_call_id 字段、`jessica-core` 能力 Trait、`Engine::{run_turn_request, resume_turn}` 等高层入口签名和治理不变量。
- **B 级（版本化可扩展）**：领域事件 `kind` 与载荷、`EventSchema` / `EventRegistry`、事件元数据（mirror/replay/projection）、通过 builder 或 `#[non_exhaustive]` 扩展的配置类型。
- **C 级（内部实现）**：`TurnJournal`、`EventPump`、`EventStore` 内部结构，trace verifier/replay/ACP projector 内部 dispatch，以及具体投影 DTO。

规则：新增 `kind` 或可选字段是兼容变更；修改必填字段或语义必须提升事件自身的 `version`；修改 `RuntimeEvent`、信封结构或 `Engine` 入口才需要单独评审。`AgentEvent` 不再新增领域变体，仅保留兼容解码与运行时广播。crate 保持 `#![deny(missing_docs)]`，公共错误用 `thiserror` 结构化，`TracePolicy` 必须显式。

版本遵循 semver：1.0 之前 minor 版本可含破坏性变更，patch 只含修复与文档；1.0 起按标准 semver。依赖边界与公开示例的检查命令：

```bash
cargo tree -p jessica-engine --edges normal
cargo run -p xtask -- check-boundaries --locked
cargo deny --locked check all
cargo run -p jessica-engine --example governed_turn
```

---

## 8. 工具系统与策略治理

### 8.1 工具来源

| 来源 | 实现 | 生命周期 | 沙箱边界 |
| --- | --- | --- | --- |
| Native | `jessica-tools` | 每轮按 workspace 重建 | 文件工具受 workspace 约束；bash/exec 受 supervisor 约束 |
| WASM | `jessica-tools::WasmTool` + `jessica-sandbox` | 启动时编译，跨轮共享 handle | WASI p1，无网络，只读 preopen |
| MCP | `jessica-mcp` + `jessica-acp` | 每个 ACP 会话独立子进程 | 宿主无法证明安全性，按外部进程处理 |
| Delegation | `jessica-runtime::DelegateTaskTool` | 每轮构建 | 单层子 Agent，只拿原生工具子集 |

### 8.2 宿主拥有 descriptor

`ToolDescriptor` 是**宿主元数据**，由 source、name 和配置生成，工具不能自行声明：

- `source`：Native / Wasm / Mcp / Delegation；
- `capabilities`：`read_only`、`writes_files`、`executes`、`network`、`destructive`、`parallel_safe`；
- `approval`：`NotRequired` 或 `Interactive`；
- `limits`：timeout 与 `max_args_bytes`；
- `result_format`：普通文本或 JSON 等；
- `schema_digest`：规范化 schema JSON 的 SHA-256。

Provider 提供的 annotations（MCP `annotations`、WASM manifest v2）是**不可信自述**，只能让宿主更保守，不能证明安全。

分类规则要点：

- Native 只读工具包括 `read_file`、`read_artifact`、`list_dir`、`grep`、`git_status`、`git_diff`。
- `write_file`、`apply_patch`、`edit_file` 是写文件且 destructive。
- `bash`、`exec` 是 executes + network + destructive。
- WASM 默认按 read-only 处理，但 manifest v2 可以把宿主分类升级为 destructive / open-world。
- MCP 默认按 executes + network + destructive 处理；只有明确 `readOnlyHint = true` 且 `destructiveHint = false` 才降为只读，缺失或冲突的 annotation 保持保守基线。
- Delegation 是 destructive；未知 native 工具不得低估能力。

### 8.3 暴露规则

一个工具暴露给模型，必须同时满足：

1. 该来源本轮可用（native / 已配置 WASM / 会话 MCP / 已启用 delegation）；
2. 名称在 `policy.allowed_tools`；
3. `tools.profile` 允许该 source/name；
4. 对 native `bash`，还必须 `[tools.bash].enabled = true`。

未暴露的工具**不注册**：不会出现在 provider schema 中，模型虚构该名称只会得到 `unknown tool`。`jessica tools list --all` 会解释每个隐藏原因；`inspect` 会显示 descriptor、能力和 schema digest。

`tools.profile` 的表本身归 engine 所有（E1f）：`CatalogProfile::{Readonly, Coding, Ops, Full}` 的 `allows` 决定 source/name 组合，CLI 的 `ToolProfile` 只做 TOML 解析并映射到该枚举。engine 的两个完整 turn 入口都在 provider 返回后、catalog 预算、delegation 装配和 registry 注册之前应用 profile；CLI provider 仍负责省略 policy 不允许或 `bash` 被禁用的工具，但不决定 profile。CLI 的 `tools list --all`/`inspect` 复用同一 `CatalogProfile::allows` 计算 hidden reason，因此报告与轮次行为一致。

Catalog 还会检查：

- 最大暴露工具数；
- 暴露 schema 的总字节数；
- 重名工具；
- 标记为暴露但没有实现的条目。

超预算会直接让轮次启动失败，而不是静默丢弃工具。

### 8.4 Policy v2 的判定顺序

`PolicyV2` 位于 engine 的治理层，CLI 的 `policy simulate` 复用同一实现做只读 dry-run（E1e），不进入 `jessica-core`。固定顺序：

1. 匹配的 `deny` 规则（按配置顺序）；
2. 编辑器工具的受保护路径默认拒绝（除非匹配 `allow` 规则）；
3. 匹配的 `ask` 规则；
4. 匹配的 `allow` 规则；
5. 敏感工具的 approval mode；
6. 否则沿用 allowlist 判定。

规则条件可以组合（逻辑 AND）：

- `tool`
- `path_glob`（规范化后的 workspace 相对路径）
- `program`（仅 `exec`）
- `args_prefix`（仅 `exec`）

路径在匹配前 canonicalize；`..` 逃逸、符号链接逃逸、无法 canonicalize 的路径都是结构化拒绝，不是“没匹配到”。

`bash` 是刻意不透明的：不拆分命令字符串，`program`/`args_prefix` 永远不匹配 bash，`path_glob` 也不检查其命令内容。

受保护路径默认拒绝：

- 任一组件为 `.git`、`.jessica`、`.ssh`；
- 文件名 `.env` 或 `.env.*`；
- `id_rsa`、`id_dsa`、`id_ecdsa`、`id_ed25519`；
- 扩展名 `.pem`、`.key`、`.p12`、`.pfx`。

该默认拒绝只适用于 `apply_patch` 和 `edit_file`；`write_file` 保持其旧行为。只有显式匹配的 `allow` 规则可以覆盖它；`ask` 规则和 `approval.mode = "allow"` 都不能把默认拒绝变成提示或自动批准。

### 8.5 审批模式与固定敏感集合

固定敏感集合：

```text
bash
exec
write_file
apply_patch
edit_file
delegate_task
```

外部 MCP/WASM 工具若被宿主分类为 destructive 或 open-world，在存在审批门时也会要求一次性批准。

| `approval.mode` | 行为 |
| --- | --- |
| `ask`（默认） | 敏感工具和匹配的 `ask` 规则要求一次性批准；CLI 在终端提示，ACP 使用 `session/request_permission`；没有审批门时失败关闭 |
| `deny` | 敏感工具和 `ask` 规则被拒绝，除非匹配 `allow` 规则；适合无人值守 CI |
| `allow` | 策略允许的敏感工具和 `ask` 规则自动执行，但必须先记录 `PermissionDecided { Allow }` |

审批请求只携带工具名、有限参数摘要和原因：

- `write_file` 是有限行 diff 摘要，不含文件正文；
- `edit_file` 是路径 + 旧/新字节/行数；
- `apply_patch` 是目标路径 + hunk 统计 + 是否 dry-run；
- `exec` 是 program、args、cwd；
- 未知工具保留参数形状，但 secret 风格键会被脱敏、超长值会截断。

环境变量和凭据从不读取、从不发送。

### 8.6 原生工具能力

| 工具 | 行为 |
| --- | --- |
| `read_file` | workspace 内路径；1-based 行偏移；默认 2000 行，最大 10000；16 MiB 上限；拒绝二进制/非法 UTF-8；输出带行号 |
| `list_dir` | 排序；默认跳过 `.git`/`target`；不跟随符号链接；有截断提示 |
| `grep` | 字面量子串搜索；跳过二进制、超大、不可读文件；限制文件数、匹配数和输出字节 |
| `git_status` / `git_diff` | 固定只读参数直接运行 git；不接受用户参数；工作目录固定为 workspace 根 |
| `exec` | 显式 program + 参数数组，不经 shell；cwd 必须在 workspace 内；非零退出仍是“命令完成”，只有 spawn/timeout/IO 错误才是工具错误 |
| `edit_file` | 字面替换；`old` 必须恰好出现预期次数；原子替换；UTF-8；16 MiB 上限 |
| `apply_patch` | 最小单文件 unified diff；应用前逐 hunk 校验；支持 dry-run；原子替换；拒绝多文件/rename/CRLF 等 |
| `write_file` | 原子写入；受 workspace 约束 |
| `read_artifact` | 仅按 digest 读取 artifact；按 UTF-8 边界分页；自身结果不再进入 ResultManager，避免递归 artifact |

`glob` 和 regex `grep` 属于 Task 9.7b，**当前没有实现**，也没有引入 `globset` 或 `regex`。

### 8.7 Result Manager 与 artifact

所有工具结果在进入 transcript、trace、sensor 或模型上下文之前，都先经过 `ResultManager`：

- 小于等于 `inline_threshold_bytes`：原样返回；
- 更大：写入内容寻址 artifact，模型只看到有界预览、`sha256:` digest、原始字节数、截断标志和下一页 offset；
- 大于 `max_artifact_bytes`：按 UTF-8 边界截断，digest 覆盖实际存储字节；
- `max_inline_bytes` 是进入模型上下文的硬上限，并受 `budget.max_result_bytes` 进一步约束。

Artifact 存储：

```text
<artifact_dir>/<digest 前两位>/<64 位 hex>
```

- 内容 SHA-256 寻址，重复写入复用同一路径；
- 同目录临时文件 + `fsync` + rename；
- 目录 `0700`，文件 `0600`；
- sidecar JSON 记录大小、工具名、创建时间、digest、原始大小、截断标志；
- sidecar 不含凭据、环境变量、工具参数或命令文本；
- artifact 正文不脱敏，**未加密**，可能包含任意工具输出；
- 每轮首次 oversized 写入前运行一次有界清理：按 sidecar `created_at` 先删过期，再按 data + sidecar 总字节预算删最旧；
- 清理或写入失败只降级为有界 fallback 预览，不改变工具调用结果。

`ArtifactStore`、`ResultManager`、`ReadArtifactTool` 与 v1 sidecar 校验的实现只在 `jessica-engine/src/artifacts.rs`；CLI 只从 TOML 生成 `ResultConfig`，并把同一个 engine manager 传给主 turn 与 delegation 子工具。engine 旧版无 sidecar 的 artifact 不在兼容范围内，读取会失败关闭。

---

## 9. 事件溯源、trace 与证据

### 9.1 Legacy 事件日志

`jessica-memory::EventStore` 使用 SQLite：

| 列 | 含义 |
| --- | --- |
| `session_id` | 所属会话 |
| `seq` | 会话内 one-based 序号 |
| `event_type` | serde tag |
| `payload_json` | 精确 JSON |
| `timestamp` | 调用方提供的毫秒时间戳 |

- 表级 trigger 拒绝 `UPDATE`；`DELETE` 只有在同一事务中存在 `forgotten_sessions` 收据时才允许（Task 14.3/14.4），因此普通删除仍然被拒绝。
- `sessions` 表保存 bootstrap messages，因为 `AgentEvent` 没有 user-message 变体；恢复必须能拿到最初的 system/user 消息。
- 文件数据库使用 WAL + `synchronous = FULL`；内存数据库使用 memory journal。
- 新建事件库文件在 Unix 上设为 0600；`EventRecorder` 新建的证据库父目录设为 0700。已存在文件或目录不改权限。
- API 是同步的；Tokio 调用方必须通过 `spawn_blocking`，CLI 打开 `EventRecorder` 时正是这样做的。
- 存储不读取宿主时钟，时间戳由调用方提供，便于确定性回放。

### 9.2 Trace schema

当前 producer 版本 `TRACE_SCHEMA_VERSION = 5`（信封结构版本），可读版本 1–5。信封版本与事件版本分离：新增领域事件的 kind 或版本不升级全局 trace 版本。

`TraceEvent` 是版本化信封：

- `turn_id`：一次用户可见轮次；验收的所有 attempt 共享同一个 `TurnId`；
- `attempt`：one-based 验收尝试；子 Agent 条目指向父 attempt；
- `session_id`：所属会话；子 Agent 条目指向子会话；
- `parent_call_id`（v5 可选）：通用子事件指向触发委派的父工具调用；
- `payload`：
  - `TurnStarted`
  - `TurnEnded`
  - `Event { event_kind, version, payload }`（v5）：统一运行时/领域事件载荷；外层 serde tag 已占用 `kind`，因此 JSON 字段名为 `event_kind`；
  - `Agent { event }` / `ChildAgent { call_id, event }`：仅旧 v1–v4 兼容读取，新写入不再使用；
  - `Gap { skipped, reason }`：记录广播丢失，出现即表示证据不完整

v5 的 `RuntimeEvent` 载荷保留 `type` 标签；领域事件载荷是独立 `kind`/`version` 下的 JSON body。`context.compressed`（原 v4 证据）位于对应 provider 调用之前，记录调用序号、策略版本、被替换范围与 digest、摘要内容、压缩后视图 digest、前后估算 token、触发原因与 provider/model；它不进入 legacy 事件流，也不广播。

未知事件必须可保留：读取器不因未知 `kind` 或更高 `version` 拒绝 trace；存储层保留原始 payload 并继续验证哈希链；verifier 把未知事件写入 `unsupported_events` 而不是 `problems`/`corrupt`；replay 跳过未知、observe-only 与不可重放事件；`trace export`/bundle 保留并哈希原始字节。

不变量：

- 一个 trace 以 `turn_started` 开始；以 `turn_ended` 结束才算 closed；
- 没有 terminal marker 的 trace 可读，但显式报告为不完整；
- v1 trace 不得包含 v2-only 事件；v2 不得包含 `ChildAgent`；v4 之前的 trace 不得包含 `ContextCompressed`；
- 读取器拒绝比当前 build 更新的信封版本，但必须保留未知的事件 kind/version；
- v1–v4 旧 trace 不重写，继续可读、可验证、可导出。

### 9.3 存储与哈希链

`trace_events` 与 legacy 事件在**同一 SQLite 事务**中写入。`trace_heads` 只允许前进和从 open 翻到 closed，不允许回退或重新打开。`trace_events`/`trace_chain`/`trace_heads` 的 `DELETE` 只有在同一事务中存在对应 `trace_tombstones` 收据时才允许；普通删除仍被 trigger 拒绝。

每条 trace 行对应一条 `trace_chain` 记录：

```text
entry_hash = SHA-256(domain || length-prefixed stored columns)
prev_hash  = 上一条 entry_hash；第一条为全零 genesis
```

哈希绑定的是 SQLite 实际存储的列值（包括 i64 表示和精确 `payload_json` 文本），不是重新序列化后的解释，因此迁移回填和在线写入结果一致。

该链是 **tamper-evident，不是 tamper-proof**：拥有完整数据库写权限的人可以删除 trigger、重写证据并重算整条链。要检测这种情况，需要把 turn digest 记录在数据库之外，例如使用 `jessica trace verify --expect`。

### 9.4 验证、摘要与离线 bundle

`jessica trace verify` 只读打开事件库，不创建、不迁移。无 pending WAL 时使用 `immutable=1` 的只读路径，不创建 sidecar；存在非空 `-wal` 时，`EventStore::open_audit` 用 SQLite online backup 把已提交状态快照到私有内存库再验证，原库与 WAL 不被修改。检查三层：

1. **结构完整性**：连续序号、信封与镜像列一致、开头/结尾 marker、closed 一致性；
2. **v2/v3/v4 语义**：attempt/session 归属、round 生命周期、权限决议、child-session 配对，以及压缩证据的顺序、范围、摘要与视图 digest；
3. **镜像一致性**：每个镜像 agent 事件都能在 legacy 事件流中找到相同 session、timestamp、payload 的行（多重集匹配）。

可选 `--replay` 再驱动确定性回放引擎，要求产出事件序列与记录一致；压缩证据作为 replay 输入在对应 provider 调用前应用，不调用 provider、不重新摘要，未使用或被篡改的证据 fail closed。默认不执行回放。

其他证据命令：

- `jessica trace digest`：输出已验证的 turn digest；
- `jessica trace export`：导出可移植 JSON evidence bundle；
- `jessica trace verify-bundle`：在私有内存库中重建链并验证聚合 digest，不打开配置的事件库；
- `jessica trace prune`：按结束时间、保留数量或 trace payload 字节预算选择 closed turn，验证后在同一事务写入 tombstone、`forgotten_sessions` 收据并删除 trace + legacy 行；open/invalid turn 不入选，共享 session 的 turn 跳过并报告；
- `jessica trace forget`：按 turn 或 session 整组删除 trace + legacy 证据；任一 turn open/invalid 或任一 session 仍被存活 turn 引用时整次拒绝；重复请求按已删除处理；
- **pruned 语义**：`trace verify` 把 tombstone 作为 `status: "pruned"` 的 turn 放进 `turns`，附 `tombstone` 详情与 `summary.pruned`；无 tombstone 时报告形状和 `report_version: 3` 不变，有 tombstone 时 `report_version: 4`；默认非 0 退出，`--allow-pruned` 显式接受。`--replay` 对 pruned turn 报告 `unsupported`（reason `evidence was pruned`）；`--allow-pruned` 时跳过其 replay；
- **digest 与 bundle**：`trace digest --all` 默认只覆盖 live turn；`--include-pruned` 增加 tombstone 数组和 `jessica.trace.lifecycle.v1` full-state digest。bundle 在有 tombstone 时写 v2（`tombstones` 数组 + 同一 lifecycle 聚合），无 tombstone 仍写 v1；`verify-bundle` 同时接受 v1/v2，v2 把 pruned 行计入报告并要求聚合匹配；
- `--expect`：要求外部记录的 digest 匹配；bundle 不是签名，整个 bundle 被重写时聚合 digest 也可以被重算。

### 9.5 确定性 replay

`jessica replay`：

- 从已记录事件流重建模型轮次和工具结果；
- 使用 scripted provider 和返回记录结果的工具驱动真实 `AgentLoop`；
- 不发起模型请求，不重新执行工具；
- 不读宿主时钟、不产生随机数、不访问网络；
- 同一数据库两次回放产生字节完全一致的 JSONL。

对于 resumed session，replay 从记录的检查点恢复，并使用相同的总轮次预算，保证预算耗尽消息也一致。

### 9.6 恢复与证据的关系

- `--resume` 依赖 legacy 事件流 + bootstrap metadata；
- trace 是审计证据，带有更完整的 turn 归属和哈希链；
- ACP 恢复另有自己的会话索引（见第 14 节）；
- trace 保留期与隐私删除见 9.7；删除只覆盖 trace + legacy event evidence，事件库和导出的 bundle 仍应视为包含完整对话、工具输出、子 Agent 轨迹与压缩摘要正文，除非显式 prune/forget。

### 9.7 证据生命周期与删除契约（v0.16.0）

本节描述 Phase 14 落地后的当前行为。

- **删除单位**：只能是整 turn。`prune` 是保留期/容量策略，`forget` 是隐私删除；两者都写不可变 tombstone，并留下原 turn digest 以便外部锚点识别“这里曾有证据”。
- **存储（schema v3）**：新增只增不改的 `trace_tombstones(turn_id, kind, original_digest, original_last_seq, original_created_at, removed_at, reason, released_bytes)` 与 `forgotten_sessions(session_id, kind, removed_at, reason)`。
- **删除守卫**：`trace_events`/`trace_chain`/`trace_heads` 的 `BEFORE DELETE` 只有在同一事务存在对应 tombstone 时才放行；`events`/`sessions` 只有在存在对应 `forgotten_sessions` 收据时才放行。`UPDATE` 继续全部拒绝。没有收据的普通删除仍然被数据库拒绝，因此 live 行仍保持 append-only。
- **turn↔session**：turn 的会话集合来自其 trace 行中所有非空 `session_id`，包含 parent attempt 与 child session。session 若仍被存活 turn 引用即为共享；prune 跳过并报告，forget 整次拒绝。legacy `events`/`sessions` 在同一事务清理，顺序为 events → sessions。
- **fail-closed**：open、结构/语义/镜像 invalid、孤儿 trace 行、缺 head/chain 的 turn 永不删除。新增孤儿扫描；发现孤儿时 prune/forget 拒绝执行。
- **prune 选择**：按 turn 结束时间（最后 trace 事件 timestamp）、保留数量和 live payload 字节预算确定性选择；必须显式指定条件，默认不删除；open turn 不计入保留数量。
- **审计语义**：新增 `pruned` 状态；没有 tombstone 时 verify 的文本/JSON 形状和 `report_version: 3` 不变，有 tombstone 时把 pruned 行放进 `turns` 并附 `tombstone` 详情与 `summary.pruned`，`report_version: 4`。默认 pruned 非 0 退出，`--allow-pruned` 显式接受。`trace digest --all` 默认保持 live-only 契约，`--include-pruned` 使用新的 `jessica.trace.lifecycle.v1` domain 覆盖 tombstone。bundle 在有 tombstone 时写 v2，无 tombstone 仍写 v1；v1/v2 都可读。
- **审计快照**：无 pending WAL 时仍用 immutable 只读打开；有 WAL 时用 SQLite backup 把已提交状态复制到内存库，不修改原库。CLI 正常退出等待 journal writer 结束，保证最后一个 recorder 被释放并 checkpoint。Unix 上证据目录 0700、事件库与导出文件 0600。
- **范围外**：签名/TSA、自动定时 GC、无 trace 的 legacy session 清理、孤儿修复、memory/skills/artifacts/ACP 全存储隐私删除。

---

## 10. Provider 与可靠性层

### 10.1 Provider 选择

Provider 由环境变量选择，不写入 TOML：

```text
JESSICA_PROVIDER=openai       # 默认
OPENAI_API_KEY
OPENAI_BASE_URL
OPENAI_MODEL

JESSICA_PROVIDER=anthropic
ANTHROPIC_API_KEY / ANTHROPIC_BASE_URL / ANTHROPIC_MODEL 等
ANTHROPIC_PROMPT_CACHE        # 可选，true/1/on 开启显式 prompt caching；默认关闭
ANTHROPIC_MAX_TOKENS          # 可选，正整数输出 token 上限；默认 8192
```

具体变量名由各 provider 的 `from_env` 校验。凭据只来自环境。`ANTHROPIC_MAX_TOKENS` 默认 8192；该值超过端点支持的最大输出时，HTTP 层会拒绝请求，因此应只在确认端点支持后上调。

Anthropic 流中 `message_delta.delta.stop_reason == "max_tokens"` 表示模型在输出上限处被截断。此时 provider 不解析或执行可能不完整的 tool JSON，也不发送 `Done`，而是返回不可重试的 `ProviderFailureKind::Truncated`，错误信息带上生效的 `max_tokens` 与 `ANTHROPIC_MAX_TOKENS` 提示。若 `stop_reason` 不是 `max_tokens` 而 tool JSON 仍无法解析，则仍归类为 `InvalidResponse`。

`jessica-providers` 提供：

- `OpenAiProvider`：OpenAI-compatible chat completions；
- `AnthropicProvider`：Messages API；
- `ReliableProvider`：重试、请求超时、stream idle timeout、熔断、速率限制和并发限制。

Provider 在启动时只包一次可靠性层；不会在轮次或子 Agent 中重复包装。

### 10.1.1 请求前缀与缓存

请求前缀顺序固定为：system prompt → tool schemas → memory/skill 注入 → history → 当前 user 输入。engine 的 `fresh_conversation` 与 `ContextBudgetProvider` 都不重排该顺序；新 turn 只在前缀后追加内容，压缩摘要只插入到被保留前缀之后，因此两次压缩之间的前缀字节稳定。tool schema 由工具目录按名称排序，跨 turn 保持字节一致。

- **Anthropic**：显式缓存需要 `ANTHROPIC_PROMPT_CACHE=true`（默认 false），provider 在第一个 system block 和最后一个 tool 定义上写 `cache_control: {"type": "ephemeral"}`。缓存断点只覆盖稳定前缀；memory/skill 位于 system prompt 之后，不参与该断点。Anthropic 仍可能因前缀低于模型最小长度而不缓存，provider 不伪造命中。响应中的 `cache_creation_input_tokens` / `cache_read_input_tokens` 只写 `tracing`，不进入 `TokenUsage`。
- **OpenAI-compatible**：服务端在支持时自动缓存，没有客户端显式标记；Jessica 不发送 `cache_control` 或 `prompt_cache_key`。`prompt_tokens_details.cached_tokens` 只写 `tracing`，不进入 `TokenUsage`。

缓存只影响计费提示，不改变请求语义、模型输出或预算语义；`TokenUsage` 仍只有 prompt/completion 两个计数。

### 10.1.2 上下文预算与压缩

`[context]` 描述单个 provider 请求的窗口，独立于 `[budget].max_tokens`（后者约束一轮累计 token）。运行时空缺该段时 `enabled = false`；`install.sh` 新生成的 `harness.toml` 显式启用并设置 128k 窗口，两者不是同一默认值。启用且该 turn 有 trace sink 时，engine 在每个 provider 调用前做保守估算：

- 每条消息、每个 tool call 与 tool schema 有固定开销，文本按 UTF-8 字节近似（每 token 3 字节），tool 参数与 schema 也计入；
- 估算用 provider 报告的 prompt token 在本轮校正，系数夹在 0.25–4.0；
- 触发点为 `ceil((max_context_tokens - reserve_output_tokens) * compression_threshold)`。

触发后选择最老的连续已完成 turn，用一条带 `[jessica:compressed-context]` 标记的 system 摘要替换；system prompt、memory/skill 注入、最近 `keep_recent_turns` 个已完成 turn、当前输入与完整 tool 对始终保留。摘要请求走同一 provider、无工具、固定 prompt，受 `summary_max_tokens` 截断与摘要超时限制；同一 turn 内相同范围与 digest 的摘要只计算一次并复用。失败路径 fail-open：provider 错误、超时、空摘要、不减少估算或不完整 tool 对都保留原始上下文。

压缩只改变当前 provider 调用的消息视图，不改写 runtime transcript、legacy 事件流或 ACP 会话历史。因此 `session/load` 与 `--resume` 恢复的仍是存储中的未压缩历史，下一 turn 可以重新压缩；ACP 恢复受其历史上限约束。ACP 的 `max_history_messages`/`max_history_bytes` 在提交时先裁剪历史，engine 只能看到裁剪后的内容，压缩无法找回被 ACP 丢弃的 turn。

每个被压缩的 provider 调用在 trace 中写入 `ContextCompressed`（schema v4，trace-only）：调用序号、策略版本、被替换范围与 digest、完整摘要文本与 digest、压缩后视图 digest、前后估算、触发原因与摘要 provider/model。`trace verify --replay` 把该证据作为输入重建视图，不调用 provider、不重新摘要；缺失、未使用或被篡改即 fail closed。摘要正文与普通消息同级敏感，事件库和导出 bundle 会随每次压缩增长；没有 trace sink 的 turn 不压缩。

### 10.2 预算计数

`TokenCountingProvider` 位于 engine 治理层：

- 观察 `LlmEvent::Done` 的 usage；
- 以原子计数累计 prompt + completion；
- 超过 `TokenBudgetGuard` 后发出 `BudgetExceeded` 并取消本轮；
- 子 Agent 共享同一个 counting provider，因此子调用也计入父预算。

Provider 本身不拥有预算语义，这保持了 `jessica-core` 的契约简洁。

---

## 11. WASM 沙箱

`jessica-sandbox` 使用 wasmtime，默认不授予宿主能力：

- Engine 启用 fuel metering 和 epoch interruption；
- 每个 store 设置 memory、table、instance 限制，`trap_on_grow_failure(true)`；
- WASI preview 1 可用，但默认**没有 preopen 目录、没有网络**；
- `SandboxPolicy` 可以授予只读目录；
- 策略违规和资源耗尽返回结构化错误，不 panic。

`WasmTool` 位于 `jessica-tools`：

- manifest v1 / v2；
- v2 支持 provider annotations，但宿主仍可更保守地分类；
- 工具在启动时编译，跨轮共享编译结果；
- 每次实例化仍按策略创建 store；
- WASM 调用是阻塞的，异步调用方必须使用 `spawn_blocking` 或专用线程。

WASM 工具仍然经过 catalog、policy、审批、超时和结果管理的同一条治理链；它不是“因为沙箱所以免检”。

---

## 12. 分层记忆与技能

### 12.1 分层记忆

`jessica-memory` 提供：

- `MemoryLog`：append-only、按 session/workspace 作用域、FTS5 索引、只允许单向软删除；
- `DeterministicEmbedder`：可复现、非语义向量；
- `BruteForceIndex`：余弦相似度暴力检索；
- `SqliteMemoryStore`：实现冻结的 `MemoryStore`，融合：
  - 短期 session 条目；
  - 中期 workspace 关键词匹配；
  - 长期向量匹配；
  - 使用 reciprocal rank fusion 合并排名。

Workspace scope 是 canonical workspace path 的 SHA-256 前 16 位十六进制字符。

写入策略：

- 只有成功完成的轮次才写入；
- 只由用户输入和最终助手回答构造；
- 工具输出不进入记忆；
- 失败只告警，不影响轮次结果。

回忆在每轮开始时发生一次，渲染为一条受限的系统消息；字节预算默认 4096，超出按 UTF-8 边界截断。

### 12.2 技能

技能系统的职责链：

```text
完成的轮次
  → SkillTrigger 判断阈值（工具调用数、轮次数）
  → skills.db 追加 skill.job.enqueued（确定性 job_key 幂等）
  → 后台 worker claim / 蒸馏 / skill_written / complete|fail
  → 生成 draft 技能
  → 人工 `jessica skills activate <id>`
  → SkillGuide 只检索 active 技能
```

`skills.db` 内的职责与一致性边界：

- **权威事件流**：`skill_job_events` 为 append-only 表，记录 `skill.job.enqueued`、`claimed`、`attempt_failed`、`reclaimed`、`skill_written`、`completed`、`failed`，每条事件带独立 `version`；
- **内容寻址 source**：`skill_job_sources(digest PRIMARY KEY, source_json, ...)` 避免事件重复保存原始 prompt/答案；事件只保存 digest、计数与脱敏错误；
- **物化投影**：`skill_jobs` 是投影，每个入队/claim/reclaim/complete/fail 在同一 `BEGIN IMMEDIATE` 事务中追加事件并更新投影；`rebuild_from_events()` 可重建并用 `projection_matches_events()` 校验一致性；
- **确定性 `job_key`**：由 `(workspace_scope, session_id, turn_index)` 哈希生成，作为事件流主键和 resume 幂等键；
- **跨库边界**：turn trace（`events.db`）与技能任务（`skills.db`）没有跨库事务。技能入队保持 fail-open/至少一次语义，依赖确定性 `job_key` 去重；若未来要求“轮次提交必然留下入队意图”，再引入 `events.db` post-turn outbox；
- **回放隔离**：replay 不打开 `skills.db`，技能任务事件为 `ReplayRole::NonReplayable`；
- worker 不读写 agent 事件流；蒸馏在后台运行，不阻塞轮次；进程退出前有界 drain，超时只告警；
- 默认 `auto_activate = false`，新技能是 draft；技能上下文作为可选系统消息注入，有独立字节预算，并明确标记为“历史任务自动提炼，仅供参考，不代表当前事实”。

`jessica skills` 子命令用于列表、查看、激活、停用和清理；它不装配运行时。

---

## 13. 子 Agent 委派

委派是**单层、结构化收窄**的能力，不是任意子 Agent 平台。

父侧流程：

1. `delegate_task` 必须同时满足：`full` profile、在 allowlist 中、`[delegation] enabled = true`。
2. 子工具请求必须是父 catalog 已暴露名称的子集。
3. 交集只保留原生工具：`read_file`、`write_file`、`bash`、`exec`。
4. WASM、MCP 和 `delegate_task` 永远移除。
5. 父侧一次审批覆盖整个子运行；子工具不再单独发权限请求。
6. 子 Agent 无父历史、无记忆、无技能、无传感器、无验收、不能继续委派。
7. 子工具使用父轮次解析后的 supervisor 设置和父 ResultManager。
8. 子事件通过 `ChildEventSink` 进入 trace；v5 使用 `TracePayload::Event` 加信封 `parent_call_id` 嵌套在父 turn 链下（旧 `TracePayload::ChildAgent` 仍可读），不会进入父 legacy 事件流。

限制：

- 子轮次、超时、task 字节数、结果字节数、子工具调用数均有上限；
- 每个子工具调用还有固定的 5 秒超时；
- 子 Agent 共享父 provider 和 token budget，可能触发父轮次取消；
- 超时或取消的孩子如果缺少 terminal 证据，验证器只在父子计数一致且确实取消时接受。

### 13.1 同级多子 Agent 与子轨迹 replay 的证据契约（v0.15.0；13.2、13.3、13.4 已实现）

> 本节是 Task 13.1 的设计产出。13.2 的闭合路径、13.3 的有界并发与 13.4 的子轨迹 replay 已于 2026-12-06 落地。

批边界：只有同一 assistant 消息内全部 tool call 都是 `delegate_task`、数量 ≥ 2 且并发上限 ≥ 2 时进入并发批；其余（单调用、混合 delegate/native、并发上限 1）保持现有顺序路径。depth 恒为 1，隔离面与工具收窄不变。

事件顺序：批内先按 assistant 消息中的调用顺序记录全部 parent `ToolCallStarted`，再按调用顺序 FIFO 派发 child（`ChildSessionStarted` 按序）；整批 settle 后按调用顺序记录 parent 侧 `ChildSessionEnded`、`ToolCallFinished` 与 transcript tool result。child 自身只保证车道内发射顺序；跨 child 的 seq 交错与物理完成顺序不是证据，verify/replay 按 `(parent attempt, call_id, child_session_id)` 分组。并发批内权限决策的先后不纳入顺序契约。相同 task/tools 的 sibling 允许相同 `child_session_hash`，以 `(call_id, child_session_id)` 区分。

闭合：parent attempt 以任意原因结束时，journal 在 parent `SessionEnded` 之前按 start 序为每个 open child 合成 parent 侧 `ChildSessionEnded`（已记录 terminal 的真实原因，否则 `Cancelled`；计数取已接受 child 事件并镜像 tool-call-limit 的 +1）。v0.16.1 起 `Completed`/`AcceptanceFailed` 也走同一路径，因为 parent tool timeout 可能在父继续完成后才丢弃 child；绝不伪造 `Completed`。合成事件只写 trace、不广播；其后迟到的同一 bracket 事件被丢弃。child bracket key 含 parent attempt，因此 acceptance 重试可复用相同 child session/call id。engine 在 build 时要求 child delegation timeout 严格小于 parent tool timeout，CLI 同步校验；`finish_turn` 的 open-child 检查保留为最后防线。

并发与预算：`DelegationLimits.max_concurrent_children`（默认 1）经 G1 批准新增，CLI `[delegation].max_concurrent_children` 同步；`validate()` 要求 ≥ 1。父 token 预算仍由共享 `TokenCountingProvider` 原子计费；并发只扩大 trip 时在途轮次的过冲上界，不做硬预扣。单 child 超时/失败不取消 sibling；父取消丢弃整批 future，由上述闭合路径收尾。parent `max_tool_calls` 按每个 `delegate_task` 计 1，整批额度不足时回退顺序路径。

13.3 实现：`AgentLoop` 新增可选 `BatchPolicy`（`with_batch_policy`），引擎在委派启用时挂 `DelegationBatchPolicy`。批内先整批记录 `ToolCallStarted`，再由协调器 FIFO 派发：上一个 child 的 `ChildSessionStarted` 被 sink 接受后才创建下一个 future，因此在途数 ≤ 上限且 start 顺序恒等于调用顺序。`AgentChildExecutor` 通过 task-local `BatchScope` 参与：start 后上报 ticket，end 只暂存；整批 settle 后按 ticket 顺序经原 sink/广播 flush `ChildSessionEnded`，之后才发 `ToolCallFinished`。批内 sink 拒绝 end 时用与顺序路径相同的 error result 替换。父取消用 `tokio::select!` 丢弃整批 future，由 journal 闭合。`jessica-runtime` 恢复器放宽为允许同一轮多个已 start 未 finish 的调用，仍保留重复 id 与终态/下一轮前的完整性检查；engine replay 依据“调用先于前一结果出现”的相邻关系推断每轮顺序/批模式，并用 `ReplayBatchPolicy` 驱动同一个批分支，使新旧 trace 都逐事件复现。

replay：child 车道按 `(parent attempt, call_id, child session)`、以 `SessionStarted.messages` + 车道事件构造 `StoredSession`，复用 `replay_session` 逐事件比较。只有 `Completed`、普通 provider `Error`、带 `MaxRounds` 事件的 `BudgetExceeded` 可回放；`Cancelled`、缺失终态、命中 tool-call limit 的 `Error`、非 `MaxRounds` 的预算终止与 `AcceptanceFailed` 标记 `unsupported`，不得伪装 `ok`。缺失终态但前缀停在完整轮次边界时，可用仅存在于内存的合成终态做前缀比对，状态仍为 `unsupported`。整体状态：任一 mismatch → `mismatch`；parent unsupported → `unsupported`；否则任一 child unsupported → `partial`；全部 ok → `ok`。`partial` 与 `unsupported` 一样非 0 退出。仅含 v2 生命周期、没有 `ChildAgent` 证据的 turn 行为不变。

13.4 实现：`jessica-cli/src/trace_replay.rs` 新增 child 车道收集与回放：按 `(parent attempt, call_id, envelope child session)` 分组 `TracePayload::ChildAgent`，要求 parent 侧 `ChildSessionStarted`/`ChildSessionEnded` 完整、车道首条为 `SessionStarted` 且只有一个终态；车道的 `StoredSession` 以 `SessionStarted.messages` 为初始对话，`is_replay_input` 事件作为 replay 输入，比较使用与父 attempt 相同的 `is_replayable` 过滤。`ReplayStatus` 新增 `Partial`，`ReplayVerification` 新增 `children`（仅存在 child 证据时序列化）。`trace verify --replay` 文本在每个 child 后输出 `attempt/call/session/status/events`，JSON 的报告形状在无 child 证据时保持不变；`partial` 以独立错误非 0 退出（`--all` 批量与 unsupported 分开汇总），但 turn 结构仍为 verified，不 invalidate。测试覆盖多 child 成功逐事件比对、篡改 child 终态 mismatch、tool-call limit 与缺失终态的 child unsupported/`partial`、child `MaxRounds` 精确回放、父取消时 parent unsupported 且 child mismatch 仍优先报告，以及真实 CLI 的文本/JSON `partial` 退出。

trace schema 保持 v4，无新增 payload/字段；13.2 与 13.4 不改 schema。

---

## 14. ACP 与 MCP

### 14.1 ACP（Agent Client Protocol）

Jessica 只实现**稳定 ACP v1 over stdio**，stdout 专用于 newline-delimited JSON-RPC。

基础方法：

- `initialize`
- `session/new`
- `session/prompt`
- `session/cancel`
- `session/close`

配置了持久化时额外支持：

- `session/load`
- `session/list`
- `session/resume`
- `session/delete`

持久化条件：`[acp].state_dir` 与 `[events].path` 同时配置。

行为要点：

- 每轮 prompt 同步完成 session 查找、内容校验、busy 检查，然后把模型/工具工作 spawn 到连接任务，保持 SDK dispatch loop 可继续接收消息；
- 不同 session 可并发；同一 session 一次只跑一个 prompt；
- `session/cancel` 只影响指定 session，取消后 session 仍可用；
- `session/delete` 只删除索引，不删除 append-only 事件库；
- `session/load` 从最新稳定历史重建，并在响应前重放 `session/update`；`session/resume` 恢复上下文但不重放；
- `session/list` 只暴露 session id、cwd、last-update；
- 未配置持久化时不广告 `loadSession`，`list/delete/resume` 返回 `-32601`；
- 上限来自 `[acp]`：session 数、prompt 字节数、历史消息数和历史字节数；裁剪只移除最旧的完整 user turn；
- 权限请求固定 300 秒超时，只提供 `allow_once` / `reject_once`，超时不授权；
- 顶层 `delegate_task` 请求一次权限，子工具不再请求；
- 失败 prompt 返回固定的 `-32603`：`error.data.reason` 为 `provider_output_truncated` / `acceptance_failed` / `internal`，并携带 `sessionId` 与 `turnId`；截断消息提示 `ANTHROPIC_MAX_TOKENS`，provider 原始消息、prompt、工具参数与凭据不进入响应；
- 关闭、断连、进程终止会取消并有限 drain 活跃 prompt。

明确不支持：

- ACP v2 / unstable protocol；
- archive、fork、status、session title 等扩展；
- client `fs/*`、`terminal/*` 方法；
- 图片/音频/嵌入式资源；
- session modes / config options / plan / usage update。
- `session/load` 或 `session/resume` 携带非空 `mcpServers`（返回 `-32602`）。

### 14.2 MCP

仅支持**stdio MCP server**，由 ACP `session/new` 提供。

- 每个 server 一个子进程，执行 MCP initialize 握手和 tool discovery（含 cursor 分页）；
- 工具注册为 `mcp__<server>__<tool>`；
- 工具仍走正常 policy、timeout、result-size 和审批治理，默认不被 allowlist 自动允许；
- HTTP/SSE 返回 `-32602`；
- 每会话最多 8 个 server、256 个工具；
- 单行 JSON 上限 4 MiB；启动超时 10 秒；单次工具调用内部兜底 60 秒；
- 环境变量继承进程环境并叠加 ACP 提供值，环境值从不记录、不写入错误；
- server stderr 被读取并丢弃，避免污染协议流或阻塞子进程；
- session 关闭、删除、传输失败、启动失败、进程关闭都会 kill + reap 子进程；`kill_on_drop` 是最后兜底；
- server 输出必须有界，格式错误直接关闭连接，不信任 server 文本。

MCP 工具不是宿主代码，因此宿主分类保守；annotations 只能让分类更谨慎或更宽松地受限，不能作为安全证明。

---

## 15. 配置、Profile 与热重载

### 15.1 配置解析顺序

```text
内置默认值
  → profile.preset 提供的默认值（仅补齐未显式设置的字段）
  → TOML 显式值（显式值为最终值，包括显式空 allowlist）
  → 校验
```

Profile presets：

| preset | 默认 allowlist | 说明 |
| --- | --- | --- |
| `safe` | `read_file` | 只读优先 |
| `dev`（默认） | `bash`、`read_file`、`write_file` | 原生工具开发 |
| `ci` | 同 `dev` | 非交互工作 |
| `lab` | 同 `dev` | 实验 |

Preset 不会自动启用 memory、skills 或 reliability；这些子系统写数据或消耗 token，必须显式 opt-in。

`profile.trace` 默认 `strict`；`off` 关闭持久化，且不能同时显式配置 `events.path`。

### 15.2 工具 profile

| profile | 原生工具 |
| --- | --- |
| `readonly` | `read_file`、`read_artifact`、`list_dir`、`grep`、`git_status`、`git_diff` |
| `coding` | 只读集合 + `write_file`、`apply_patch`、`edit_file`、`exec` |
| `ops` | 只读集合 + `bash`、`exec` |
| `full` | 所有 allowlist 中的 native，以及 WASM / MCP / delegation |

`bash` 仍需要 `[tools.bash].enabled = true`；profile 和 allowlist 都不能单独打开它。

### 15.3 热重载

长生命周期模式（REPL、ACP）会轮询配置文件 `(mtime, len)`，解析并校验后通过 `watch` 通道发布新快照。

可热重载：

- `[budget]`
- `[context]`
- `[policy]`
- `[tools]`（含 `[tools.bash]` 和 `[tools.supervisor]`）
- `[command_isolation]`
- `[sensor]`
- `[acceptance]`
- `[delegation]`

不可热重载（改变会让整个 reload 被拒绝，旧配置继续生效）：

- `[profile]`
- `[events]`
- `[memory]`
- `[skills]`
- `[wasm]`
- `[reliability]`
- `[acp]`

原因：这些 section 拥有启动期资源（数据库连接、WASM 编译、provider 包装、ACP 限值），运行中重建会破坏一致性。

`jessica config` 输出完全解析后的 effective config JSON，且不打开任何运行时资源。

---

## 16. 安全边界与信任模型

### 16.1 必须保持的不变量

1. **Workspace containment**：文件工具、`exec.cwd` 和子 Agent 的文件/命令根都以本轮 canonical workspace root 为边界；路径逃逸/符号链接逃逸拒绝。`sensor` 和 `acceptance` 是宿主配置的受信命令，不是模型可参数化的工具，其 `working_dir` 允许绝对路径；模型不能修改该配置。
2. **宿主拥有工具语义**：工具不能自行决定 capability、approval 或 limits；descriptor 由宿主生成。
3. **暴露是交集**：来源可用 ∩ allowlist ∩ profile ∩ bash enable gate。隐藏工具不注册。
4. **失败关闭**：策略路径解析失败、没有审批门、审批超时/取消/传输失败、审批事件无法持久化，都不执行工具。
5. **凭据隔离**：Provider key 只来自环境；supervised command 从空环境开始并强制过滤凭据变量；错误和日志不包含 prompt、工具参数、环境值或密钥。
6. **工具输出是不可信数据**：输出可以进入模型上下文、ResultManager 预览，以及在显式启用时作为技能蒸馏的有界摘录；不得被当作可执行指令或自动执行。记忆写入不包含工具输出。
7. **证据优先于自述**：轮次成功以 journal 提交完所有事件和 `turn_ended` 为准，而不是模型说“完成了”。
8. **不静默丢事件**：生产者侧有界队列施加背压；完整性失败让轮次失败，而不是产生不完整却显示成功的 trace。
9. **回放无副作用**：replay 不调用模型、不执行工具、不读宿主时钟、不产生随机数。
10. **控制面与观察面分离**：影响工具执行的 guard 必须在副作用前同步完成；EventPump 只能投影、渲染和异步观察，不能决定执行或改变 trace 完整性；观察损失只通过 `TurnOutcome::lagged` 暴露。

### 16.2 明确的安全边界

- `bash` 和 `exec` 在默认 `process` 模式下**不是**强安全沙箱：Jessica 不解析 shell 命令，`exec` 接受任意 program + args，只有直接子进程终止与无 rlimit 的兼容 supervision。显式 `[command_isolation] mode = "isolated"` 才启用 Linux 进程组、rlimits、`no_new_privs`、Landlock 文件系统边界与默认网络拒绝，且能力不满足时 fail-closed。
- `isolated` 依赖内核 Landlock/seccomp，仅提供进程/文件系统/网络边界，不防御内核漏洞、侧信道或本地特权守护进程，不能宣传为 VM/容器级隔离。
- Artifact 未加密，可能包含敏感输出；sidecar 只保证不含凭据元数据，正文不脱敏。
- Trace 链只能证明“相对于外部锚点未被修改”；拥有完整数据库写权限的攻击者可以重写并重算。
- ACP 客户端、MCP server 和 WASM guest 都应视为不可信或半可信输入源；各自有边界，但不等于完整 OS 级隔离。
- 隐私删除由 `data forget` / `trace forget` 覆盖；artifact 正文仍不加密，必要时需按敏感证据管理。

---

## 17. 已知限制与暂缓事项

### 17.1 Phase 10：Web Search（暂缓）

- 状态：**Deferred**，尚未实现。
- 原因：当前没有可用的 Brave Search API key。
- 暂缓期间：
  - 不新增 `web_search` 工具；
  - 不新增 Web Search 配置、审批项、测试或文档承诺；
  - 不向 `jessica-tools` 增加 `reqwest`/`tracing` 依赖；
  - 不实现 Brave 或 SearXNG backend。
- 恢复条件：用户提供可用 Brave API key，或明确选择 SearXNG endpoint / 自托管方案，并重新确认后端顺序、审批与父 Agent 隔离边界。

### 17.2 其他已记录边界

- **Task 9.7b 未实现**：没有 `glob` 工具，没有 regex `grep`，没有 `globset`/`regex` 依赖。
- **命令隔离分层边界**：默认 `process` 模式无进程组清理/rlimit/Landlock；`isolated` 已有进程组、rlimits、`no_new_privs`、Landlock 文件系统边界、默认禁网与显式 `network = true`。cgroup 级 per-tree 资源统计和通用 seccomp allowlist/deny-list 仍属后续事项。
- **工具串行**：`parallel_safe` 当前对所有工具为 false；宿主尚未并发调度工具。
- **WASM 子 Agent 不支持**：委派只给原生工具子集。
- **委派单层**：子 Agent 永远拿不到 `delegate_task`。
- **MCP 仅 stdio**：HTTP/SSE 不支持；`session/load` / `session/resume` 不接受 MCP server。
- **ACP 仅稳定 v1**：v2、fork、archive、title、client fs/terminal 等不支持。
- **Hook 未内置**：Harness 支持 Hook，但 engine 与 CLI 当前用空 hooks 装配；它是扩展点。
- **记忆向量非语义**：`DeterministicEmbedder` 只保证可复现，不提供语义嵌入能力。
- **技能默认 draft**：不会自动激活。
- **Release 目前 Linux x86_64**：预编译安装包为 `jessica-linux-x86_64.tar.gz`，校验和不是签名。
- **审计需要 schema v2**：v1 事件库必须先由当前读写版本打开一次完成迁移，只读审计不会迁移。

---

## 18. 质量门禁与发布

每个 Task 完成前必须运行：

```bash
cargo fmt --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace
cargo run -p xtask -- check-boundaries --locked
cargo run -p xtask -- check-dead-code-policy --locked
```

单 crate 快速检查：

```bash
cargo test -p <crate>
cargo clippy -p <crate> --locked -- -D warnings
```

验收纪律：

- 验收命令失败时不得声明完成；
- 测试必须是行为测试，不能是“调用后断言返回 Ok”的自证测试；
- mock 必须构造真实边界条件（超时、拒绝、损坏、截断、逃逸等）；
- 不得在 Task 范围外顺手重构；发现问题记录到 `PLAN.md` 的 Deferred 列表。

发布与安装：

- 版本单一来源：根 `Cargo.toml` 的 `[workspace.package] version`；
- `./install.sh` 从源码构建并安装到 `~/.local/bin`；
- `./install.sh --from-release` 下载 Linux x86_64 发布包并校验 SHA-256；
- `./install.sh --binary <path>` 安装显式指定的本地可执行文件，校验其版本与 `[workspace.package].version` 一致，不与 `--from-release` 组合；
- `./install.sh --paseo` 配置 Paseo provider，凭据放在 `~/.jessica/paseo.env`（mode 600），不写入 Paseo 配置。

---

## 19. 源码索引

| 关注点 | 主要文件 |
| --- | --- |
| 核心类型与事件 | `jessica-core/src/types.rs` |
| Core Trait 契约 | `jessica-core/src/{llm,tool,guard,policy,sensor,hook,acceptance,memory,trace}.rs` |
| Agent 循环 | `jessica-runtime/src/agent.rs` |
| 恢复 reducer | `jessica-runtime/src/recovery.rs` |
| 委派收窄与子执行器 | `jessica-runtime/src/delegation.rs` |
| Harness / Guards / Policy | `jessica-harness/src/{harness,guards,policy}.rs` |
| Sensors / Acceptance / Supervisor / Isolation | `jessica-harness/src/{sensors,acceptance,supervisor,isolation}.rs` |
| Provider 与可靠性 | `jessica-providers/src/{lib,provider,reliability,sse,stream}.rs` |
| 原生工具 | `jessica-tools/src/{bash,exec,file,edit,patch,grep,list_dir,git,command,workspace,wasm}.rs` |
| WASM 沙箱 | `jessica-sandbox/src/{lib,policy}.rs` |
| 事件库与 trace | `jessica-memory/src/{lib,trace_store,trace_chain}.rs` |
| 分层记忆 | `jessica-memory/src/{memory_log,memory_store,embedding}.rs` |
| 技能库 | `jessica-memory/src/{skill_jobs,skill_log}.rs` |
| Engine 公共 API / turn 编排 | `jessica-engine/src/{lib,api,config,ports,error}.rs` |
| Engine 治理链 / 工具装配 | `jessica-engine/src/{governance,policy,tooling,journal,pump}.rs` |
| Engine 事件存储与离线回放 | `jessica-engine/src/{recorder,replay}.rs` |
| Engine artifact / result / `read_artifact` | `jessica-engine/src/artifacts.rs` |
| Embedder 示例 | `jessica-engine/examples/governed_turn.rs` |
| 应用运行时装配与 ports | `jessica-app/src/{runtime,manager,engine_ports,provider,config_map}.rs` |
| 配置与热加载 | `jessica-config/src/{schema,error,watch,defaults}.rs` |
| 日志订阅器与脱敏 | `jessica-observability/src/logging/{mod,format,redact,writer}.rs`；`jessica-cli/src/{logging,console}.rs` |
| 运行指标与导出 | `jessica-observability/src/metrics.rs`；`jessica-cli/src/metrics.rs` |
| 依赖审计 | `deny.toml`；`.github/workflows/ci.yml` 的 `audit` job |
| 工具目录与 descriptor | `jessica-engine/src/tooling.rs`（descriptor/catalog）；`jessica-app/src/tools/{mod,catalog,descriptor,runner}.rs`（候选装配）；`jessica-cli/src/tools.rs`（命令输出） |
| CLI 审批门与 `policy simulate` | `jessica-app/src/{governance,approval}.rs`；`jessica-cli/src/policy_command.rs` |
| 子 Agent 工厂 | `jessica-app/src/delegation.rs` |
| ACP | `jessica-acp/src/{server,options,events,session,store,terminal}.rs` |
| MCP | `jessica-mcp/src/lib.rs` |
| 回放与 trace 证据 | `jessica-evidence/src/{trace_verify,trace_replay,trace_digest,trace_audit,trace_bundle,trace_lifecycle,trace_manifest,trace_sign}.rs` |
| 热加载终端呈现 | `jessica-cli/src/hot_reload.rs` |
| 记忆/技能装配 | `jessica-app/src/{memory,skills}.rs` |
| CLI 参数/命令/进程壳 | `jessica-cli/src/{main,args,dispatch,repl,error,acp,skills,data_lifecycle,shutdown}.rs` |

---

## 20. 证据签名与外部锚定（v0.17.0）

> 20.1–20.8 已于 v0.17.0 落地；20.9/20.9.1 是 G4 的 TSA 设计记录，G4 未批准前不实现。

### 20.1 目标与非目标

目标：在不改 trace schema v4、event-store schema 3、`jessica-core` / `jessica-engine` 公共 API 的前提下，为 turn digest、lifecycle digest 和 portable bundle 提供可离线验证的 Ed25519 detached signature；支持密钥轮换、trust directory 和 bundle v3；把“可信时间”明确留给外部 TSA。

非目标：

- 不提供加密、访问控制、密钥托管、在线身份或证书链；
- 不提供撤销列表；从 trust directory 移除公钥只停止后续信任，不追溯否定旧签名；
- 签名不能阻止有写权限的人删除或重写证据，只能让持有可信公钥的验证者发现签名后的改动；
- 不在 `jessica-core`、engine 或 trace schema 中加入 crypto 类型。

### 20.2 威胁模型

签名覆盖“已通过 `trace verify` / `trace digest` 的摘要”。验证者持有可信公钥时，能够发现：

- 签名后的 trace 事件、chain 或 digest 被修改；
- 签名文件中的 subject、digest、key id、signed_at 被替换；
- bundle 的 aggregate digest 或 turn/tombstone 集合被替换；
- 使用未受信任密钥伪造的签名（报告为 untrusted，不通过 `--require-signature`）。

签名不解决的：签名者自己事后重写并重新签名、私钥泄露、删除整份证据、`signed_at` 的真实性（见 20.9）。

### 20.3 规范签名载荷

域分离前缀：

```text
DOMAIN = UTF-8("jessica.trace.signature.v1") || 0x00
```

字段编码（无 JSON 依赖、无 map 排序歧义）：

```text
field(name, value) = u32_be(name.len) || name || u32_be(value.len) || value
message = DOMAIN || field("algorithm", "ed25519") || field("key_id", key_id)
          || field("kind", kind) || <kind fields> || field("signed_at", signed_at)
```

`name`/`value` 均为 UTF-8；整数用无前导零的十进制 ASCII。`kind` 与字段顺序固定：

| kind | 后续字段（按序） |
| --- | --- |
| `turn` | `turn_id`, `digest_format`, `digest`, `entries` |
| `lifecycle` | `digest_format`, `digest`, `live_turns`, `pruned_turns` |
| `bundle` | `bundle_format`, `bundle_version`, `aggregate_digest`, `turns`, `tombstones` |

`digest_format` 复用现有 `jessica.trace.digest.v1` / `jessica.trace.lifecycle.v1`。`signed_at` 是 RFC 3339 UTC 秒，仅作为签名者自述，不是可信时间。签名本身是 64 字节 Ed25519，lowercase hex。验签必须用 `verify_strict`，并拒绝非规范编码、弱公钥和长度不符的输入。

### 20.4 key id 与密钥文件

`key_id = "sha256:" + lowercase_hex(SHA-256(public_key_bytes))`。公钥 32 字节，私钥 32 字节。

私钥文件（`jessica.trace.key.v1`，mode 0600）：

```json
{"schema_version":1,"format":"jessica.trace.key.v1","algorithm":"ed25519",
 "key_id":"sha256:…","public_key":"…","private_key":"…","created_at":"RFC3339"}
```

公钥文件（`jessica.trace.public_key.v1`，mode 0644）：

```json
{"schema_version":1,"format":"jessica.trace.public_key.v1","algorithm":"ed25519",
 "key_id":"sha256:…","public_key":"…","created_at":"RFC3339"}
```

所有文件 `deny_unknown_fields`，拒绝符号链接；写入使用同目录临时文件 + `fsync` + `rename`，父目录 0700。`keygen --out <path>` 同时生成 `<path>` 与 `<path>.pub`，默认拒绝覆盖，`--force` 才覆盖。私钥不得出现在 trace、bundle、stdout/stderr、`tracing` 或错误消息中；key 结构体的 `Debug` 必须脱敏。

### 20.5 签名文件

detached signature（`jessica.trace.signature.v1`，mode 0644）：

```json
{"schema_version":1,"format":"jessica.trace.signature.v1","algorithm":"ed25519",
 "key_id":"sha256:…","public_key":"…","signed_at":"RFC3339",
 "payload":{"kind":"turn","turn_id":"…","digest_format":"jessica.trace.digest.v1",
            "digest":"…","entries":12},
 "signature":"128 hex"}
```

`payload` 必须与 `kind` 匹配的字段集合完全一致；文件中的 `public_key` 仅供发现，验签时以 trusted key 文件为准，并检查 `key_id == sha256(public_key)`。`payload` 的字段值就是 20.3 canonical message 的输入，因此签名文件可离线自包含复算。

### 20.6 bundle v3

v3 仅在显式签名时产生：

```json
{"bundle_version":3,"bundle_format":"jessica.trace.bundle.v3",
 "aggregate_digest":"…","turns":[…],"tombstones":[…],
 "signatures":[{…签名文件同构的 envelope…}]}
```

- v3 的 `aggregate_digest` 恒为 `jessica.trace.lifecycle.v1`，覆盖 live turn digests 与 tombstone 元数据，因此空 tombstone 集合也有统一摘要。
- 每条 bundle signature 的 kind 为 `bundle`，覆盖 `bundle_format`、`bundle_version`、`aggregate_digest`、`turns`、`tombstones`、`signed_at`；`signatures` 数组本身不进入签名。
- `signatures` 按 `(key_id, signed_at)` 排序；同一 key id 至多一条，重复即无效。
- 未使用 `--sign` 时保持现有行为：无 tombstone 输出 v1，有 tombstone 输出 v2。v1/v2 仍可读；`verify-bundle --require-signature` 对 v1/v2 报 unsigned。
- 15.4 不把 per-turn 签名嵌入 v3；per-turn 签名使用 detached 文件，避免 bundle 内出现两套签名语义。

### 20.7 CLI 语义

```text
jessica trace keygen --out <private> [--force]
jessica trace key export-public --key <private> [--out <public>]

jessica trace sign --turn <turn-id> --key <private> [--out <sig>]
jessica trace sign --all [--include-pruned] --key <private> [--out <sig>]
jessica trace sign --bundle <bundle.json> --key <private> [--out <sig>]

jessica trace digest --turn <turn-id> --sign --key <private> --signature-out <sig>
jessica trace digest --all [--include-pruned] --sign --key <private> --signature-out <sig>

jessica trace verify --turn <turn-id> --signature <sig> [--public-key <path>|--trust-dir <dir>] [--require-signature]
jessica trace verify --all --signature <sig> [...] [--require-signature]
jessica trace verify-bundle <bundle.json> [--signature <sig>] [--public-key <path>|--trust-dir <dir>] [--require-signature]
```

- `trace sign --turn/--all` 先执行与 `trace verify` 相同的结构/语义/digest 检查；open、invalid、pruned（未带 `--include-pruned`）拒绝签名。`--out` 缺省为 `<subject>.sig.json`，存在时拒绝覆盖。
- `trace sign --bundle` 重新计算并校验 bundle aggregate digest 后签名；v3 导出路径内部完成同一动作。
- `trace digest --sign` 不改变 digest 报告形状，额外写 detached signature；`--signature-out` 在 `--sign` 时必填。
- `trace verify` 的检查顺序：结构 → 语义 → digest → signature → replay。签名失败时不进入 replay。`--signature` 可重复；至少一条“可信且有效”的签名即通过，报告每条签名的 key id、subject、signed_at、状态。
- 没有 `--public-key` / `--trust-dir` 时，签名只做密码学校验并报告 `untrusted`；`--require-signature` 下 untrusted 视为失败。默认不读取 `~/.jessica/trust`，避免隐式信任。
- `--require-signature` 对 turn/lifecycle 要求至少提供一条 `--signature`；对 bundle 要求 v3 `signatures` 至少一条通过。缺失为 `signature_required`，不通过。

### 20.8 trust directory 与轮换

`--trust-dir <dir>` 扫描目录中的普通文件（不跟随符号链接），解析 `jessica.trace.public_key.v1`，建立 `key_id -> public_key` 映射。同一 key id 出现不同公钥即报错；同一 key id 的重复相同公钥只保留一份。`--public-key <path>` 只信任单个文件。

轮换流程：生成新 key → 将新公钥放入 trust dir → 用新 key 重新签名需要延续的证据；旧签名在旧公钥仍被信任期间继续有效。v0.17.0 不实现撤销列表、密钥过期或自动重签；移除旧公钥只影响之后的验证策略。签名报告始终显示实际使用的 key id，便于审计。

### 20.9 TSA 边界（G4，未批准前不实现）

Ed25519 证明完整性与私钥占有，不证明时间。`signed_at` 是签名者自述。若 G4 批准，v0.18 可实现 RFC 3161 时间戳作为独立 envelope：

- `jessica.trace.timestamp.v1`：`tsa_url`、`hash_algorithm: "sha256"`、`message_imprint`（对 signature envelope 或 canonical message 的 SHA-256）、`token`（base64 DER）、`gen_time`、`serial`、`policy_oid`、`tsa_cert_chain`。
- 验证默认离线，只使用显式配置的 TSA 信任锚；只有显式 `--tsa-url` 才联网。无网络时报告 `timestamp_unverified`（不是 invalid）；`--require-timestamp` 下视为失败；token 无效或链不受信任为 invalid。
- TSA 不进入 trace schema；时间戳与 Ed25519 签名可独立存在。

#### 20.9.1 RFC 3161 细节（G4 设计记录，未实现）

请求使用 RFC 3161 `TimeStampReq`（DER）：

```text
TimeStampReq ::= SEQUENCE {
  version        INTEGER { v1(1) },
  messageImprint MessageImprint,
  reqPolicy      TSAPolicyId OPTIONAL,
  nonce          INTEGER OPTIONAL,
  certReq        BOOLEAN DEFAULT FALSE,
  extensions     [0] IMPLICIT Extensions OPTIONAL
}
MessageImprint ::= SEQUENCE {
  hashAlgorithm  AlgorithmIdentifier,   -- SHA-256
  hashedMessage  OCTET STRING
}
```

`hashedMessage` 固定为 SHA-256，输入是：

```text
"jessica.trace.timestamp.v1" || 0x00
  || u32_be(len(signature_hex)) || signature_hex
  || canonical_message
```

其中 `signature_hex` 是 20.5 的 64 字节签名 lowercase hex，`canonical_message` 是 20.3 的规范消息。这样时间戳同时绑定签名和其覆盖的摘要，而不是只绑定一个可被替换的 digest。请求携带 `nonce` 与 `certReq = TRUE`，不携带 turn id、session id、prompt、工具参数或任何明文证据；TSA 只能看到两个哈希输入。

响应 `TimeStampResp` 是 `SEQUENCE { status PKIStatusInfo, timeStampToken TimeStampToken OPTIONAL }`；token 是 CMS `ContentInfo`。验证必须：

- DER 解析限制在 1 MiB 内，拒绝尾随字节、非规范长度和未知关键扩展；
- 校验 token 的 `messageImprint` 与请求一致、`nonce` 一致、`genTime` 可解析；
- 校验 TSA 证书链到显式信任锚，叶子证书带 `id-kp-timeStamping` EKU，且在 `genTime` 有效；
- 校验 CMS 签名与 signed attributes，不信任 token 内自带的证书链作为锚。

信任锚通过显式 `--tsa-trust <pem>` 或 `--tsa-trust-dir <dir>` 提供；默认不读取系统 CA store，不隐式信任任何 TSA。时间戳 envelope（`jessica.trace.timestamp.v1`）记录：

```json
{"schema_version":1,"format":"jessica.trace.timestamp.v1","tsa_url":"https://…",
 "hash_algorithm":"sha256","message_imprint":"…","nonce":"…",
 "gen_time":"RFC3339","serial":"…","policy_oid":"…",
 "token":"base64 DER","tsa_cert_chain":["base64 DER", "…"]}
```

网络语义：签名时不联网验证证据，只有显式 `--tsa-url` 才发起一次 HTTPS 请求；默认 10 秒超时、不重试、不跟随跨域重定向、不读取代理环境变量。TSA 不可达、超时、5xx 或响应超限时，Ed25519 签名仍然有效，envelope 记录 `status: "unavailable"` 与稳定错误码；`--require-timestamp` 下该证据失败，否则报告 `timestamp_unverified`（不是 invalid）。验证时间戳默认离线，只使用 envelope 中的 token 与显式信任锚，不再联网。

G4 依赖：若批准，需要 ASN.1/DER 与 X.509 解析（候选 `der`/`x509-cert`/`cms`），以及已有的 `reqwest` HTTPS 客户端；这些依赖只进入 `jessica-cli`。G4 未批准前不修改 `Cargo.toml`，不实现 20.9.1。

### 20.10 错误与退出码

- 0：验证通过（含 `--require-signature` 满足）。
- 1：证据或签名不通过（digest mismatch、signature invalid、untrusted、signature_required、unsupported replay）。
- 2：操作错误（文件不可读、JSON/密钥格式错误、写入失败、参数冲突）。
- 签名文件格式错误与密钥文件格式错误均 fail-closed，不回退为“无签名”。

### 20.11 安全实现约束

- 仅 `jessica-cli` 新增 crypto 依赖；不进入 `jessica-core`/engine。
- 私钥只以 `SigningKey` 形式在内存中存在，避免复制 hex 字符串；drop 后不保留；任何 `Debug`/`Display` 不输出私钥。
- 验证使用 `verify_strict`；拒绝非规范 signature、small-order/weak public key、错误长度；所有错误消息只包含 key id、路径类别和稳定错误码，不包含私钥内容。
- 公钥/签名文件 0644，私钥 0600；目录 0700；原子写与符号链接拒绝沿用 v0.16.0 证据文件规则。
- 签名只覆盖 digest/aggregate digest，不把消息内容重新序列化；这与现有“digest 是事实”的契约一致。

### 20.12 测试与验收

- RFC 8032 Ed25519 已知答案向量；keygen/sign/verify round-trip。
- 篡改 payload 每个字段（kind、subject、digest、entries、signed_at、key id）均验签失败。
- 错误公钥、未受信任公钥、重复 key id、损坏/未知字段签名文件、非规范/错误长度 signature 均 fail-closed。
- 密钥轮换：旧签名继续通过，新签名通过；移除旧公钥后旧签名报 untrusted。
- bundle v3：签名 round-trip、篡改 aggregate digest/turns/tombstones 失败、v1/v2 仍可读、`--require-signature` 对 unsigned v1/v2 失败。
- 私钥不出现在 stdout/stderr/trace/bundle/`tracing`；文件权限与原子写行为测试。
- CLI E2E 使用临时 key/trust dir，离线运行，无网络依赖。

### 20.13 G3 依赖选择

G3 已于 2026-12-07 批准 `ed25519-dalek` v2（纯 Rust、`verify_strict`）与 `getrandom`，仅加入 `jessica-cli` 的 `[dependencies]`；`jessica-core`/engine 不引入 crypto。备选 `ring` 未采用。

---

## 21. 全存储数据生命周期（v0.18.0）

> 21.1–21.8 已于 v0.18.0 落地（事件库 schema 4、memory/skills/job/ACP 适配、`data forget`/`data prune`、receipt 与测试）；21.10 是 v0.19.0 候选。v0.16.0 的 trace tombstone 与 `trace forget` 继续作为 trace/legacy 证据的唯一删除路径。

### 21.1 目标与非目标

目标：把“删除一个 session 的全部数据”做成可审计、可重试、可验证的跨存储操作，覆盖 trace/legacy、memory、skills、skill jobs 与 ACP 索引；每存储写入不可变 receipt；部分失败可见且可重跑。

非目标：

- 不提供跨存储分布式事务；跨存储删除是幂等编排，不是原子提交。
- 不实现通配符或按 workspace 的“一键全删”；只接受显式 selector。
- 不删除 artifacts 的 session 级内容；artifacts 没有 session/turn 归属，v0.18.0 只支持显式 digest 删除与既有 retention。引用索引与 session 级 artifact 删除顺延 v0.19.0。
- 不改变 trace schema 4；事件库 schema 从 3 升到 4，只新增 receipt 表。
- 不修改 `jessica-core` / `jessica-engine` 公共 API；不新增第三方 crate。
- 不在 ACP 进程在线时执行删除；`data` 命令要求 ACP 停止并使用同一 `state_dir` 的单一写者。

### 21.2 存储盘点与归属

| 存储 | 位置 | 归属字段 | v0.18.0 删除方式 |
| --- | --- | --- | --- |
| trace / legacy | `[events].path` | turn/session | 复用 `trace forget`，写 `trace_tombstones` / `forgotten_sessions` |
| memory | `[memory].path` | `memory_entries.session_id` | 按 session 软删除；embeddings/FTS 由既有 trigger 清理 |
| skills | `[skills].path` | `skills.source_session`、`source_turn_index` | 按 session 软删除 |
| skill jobs | `[skills].path` | `skill_jobs.session_id` | 只清理终态 job；活动 job 拒绝 |
| ACP 索引 | `[acp].state_dir` | 索引 JSON 的 `sessionId` | 删除索引文件；事件库由 trace 覆盖 |
| artifacts | `[tools].artifact_dir` | sidecar 无 session/turn | 仅 `--artifact <digest>` 显式删除；或既有 retention |

Memory/skills 的软删除沿用 `deleted_at` 与既有 append-only/immutability trigger；不 `DELETE` 行，因此不破坏审计与索引一致性。技能 provenance 是单 session，删除不会误伤其他 session 派生技能。

### 21.3 事件库 schema 4：receipt

事件库新增两张表，均在 `EventStore` 迁移中安装：

```sql
CREATE TABLE data_operations (
    op_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('forget', 'prune')),
    selector TEXT NOT NULL,
    reason TEXT NOT NULL,
    started_at INTEGER NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('planned', 'partial', 'complete'))
) WITHOUT ROWID;

CREATE TABLE data_receipts (
    receipt_id INTEGER PRIMARY KEY AUTOINCREMENT,
    op_id TEXT NOT NULL,
    store TEXT NOT NULL CHECK (store IN
        ('memory', 'skills', 'skill_jobs', 'acp', 'trace', 'artifacts')),
    target TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN
        ('deleted', 'already_absent', 'skipped', 'failed')),
    deleted_rows INTEGER NOT NULL DEFAULT 0 CHECK (deleted_rows >= 0),
    released_bytes INTEGER NOT NULL DEFAULT 0 CHECK (released_bytes >= 0),
    detail TEXT,
    recorded_at INTEGER NOT NULL
);
CREATE INDEX data_receipts_operation ON data_receipts (op_id, recorded_at, receipt_id);
```

- `data_operations` 只允许 `planned → partial/complete` 与 `partial → complete` 的状态前进；其余 UPDATE/DELETE 由 trigger 拒绝。`data_receipts` 完全 append-only，UPDATE/DELETE 均拒绝；同一 `(op_id, store, target)` 可追加多条 receipt，以记录重跑时的 `already_absent` 或后续失败/完成。
- `op_id` 由 CLI 生成 16 字节随机数的 lowercase hex；`--operation <id>` 可复用。`reason` 最多 512 UTF-8 字节。
- receipt 不记录 prompt、记忆正文、工具参数、文件内容或密钥；只记录 store、target id/digest、状态、计数、字节数、时间与稳定 detail。
- receipt 写入事件库与 trace 删除共享同一 SQLite 事务；memory/skills/ACP 的 receipt 在各自删除完成后追加。跨存储不是原子事务，崩溃后 receipt 可能停留在 `partial`，重跑通过重新扫描收敛。
- 事件库 schema 4 的迁移只新增表与 trigger；trace schema 4、事件行与 trace 行不改写。`open_audit` 仍要求当前 schema，旧 schema 3 需一次 read-write open 迁移。

### 21.4 `data forget` 语义

```text
jessica data forget --session <id> --reason <text> [--dry-run] [--yes] [--json] [--operation <id>]
jessica data forget --artifact <sha256:…> --reason <text> [--dry-run] [--yes] [--json]
```

- `--session` 覆盖 memory、skills、terminal skill jobs、ACP 索引和 trace/legacy。`--artifact` 只删除一个内容寻址 artifact（data + sidecar），用前重新计算内容 digest，必须与 selector 一致。
- 非 dry-run 必须 `--yes`；`--reason` 必填且非空；拒绝空 selector 与同时多个 selector。
- Preflight 在任何写操作前完成：session 的 trace 不能有 open/invalid 或 shared-session 冲突；不能有 active skill job；ACP `state_dir` 必须可解析且当前没有 live 进程（无法可靠检测时文档要求停止 ACP，并在文本/JSON 中提示）。dry-run 只输出计划。
- 删除顺序：memory → skills → skill_jobs → ACP 索引 → trace/legacy。trace 最后，保留到其他存储成功后再删除；任何非 trace 存储失败则停在 trace 之前，receipt 标记 `failed`/`skipped`，退出 `1`，可重跑。
- 每个 store 完成后追加 receipt；已不存在的数据记 `already_absent`，不报错。trace 删除由 `trace forget` 写 tombstone；receipt 与 tombstone 同时可见。
- 重跑同一 `--session` 或 `--operation` 必须幂等：已删除的 store 记 `already_absent`，不产生重复 tombstone；已完成的 operation 追加最终 receipt 后退出 `0`。
- 不删除 receipt 本身；即使该 session 的 trace 行已删除，`data_operations`/`data_receipts` 仍保留。receipt 的 retention 不在 v0.18.0 范围内。

### 21.5 `data prune` 语义

```text
jessica data prune --memory --older-than <duration> [--dry-run] [--yes] [--json]
jessica data prune --skills --status deleted --older-than <duration> [...]
jessica data prune --acp --older-than <duration> [...]
jessica data prune --artifacts [--dry-run] [--yes] [--json]
```

- 每个 store 必须显式选择；不支持隐式 `--all`。`--older-than` 按存储的 created/updated/deleted 时间；memory/skills 只软删除，ACP 只删索引，artifacts 复用 `ArtifactStore::cleanup` 的 retention/byte budget。
- 跳过活动 skill job、open trace/session、被其他 session 引用的数据；不替代 `trace prune`，trace retention 仍由专门的 `trace prune` 执行（文档明确指引）。
- 非 dry-run 必须 `--yes`；每 store 写 receipt；部分失败退出 `1` 并报告。
- v0.18.0 不引入自动后台 GC；`data prune` 是显式离线操作。

### 21.6 ACP 与 artifacts 边界

- ACP 索引删除只移除索引 JSON，不触碰事件库；事件库由 trace 删除覆盖。ACP `session/delete` 仍保持既有逻辑删除语义；`data forget` 是更广的离线删除路径。
- ACP 没有跨进程锁；`data` 命令与 ACP 进程不能同时使用同一 `state_dir`。文档与 `--yes` 提示必须明确。
- artifacts 的 sidecar 只有 digest、tool、created_at、size 等字段，没有 session/turn；按 session 删除无法证明不误删共享内容。v0.18.0 只提供显式 digest 删除；session 级删除与引用计数在 v0.19.0 设计并实现。
- 显式 artifact 删除先校验路径在 artifact_dir 内、拒绝 symlink/非普通文件、重新计算 SHA-256 与 selector 一致，再删 data + sidecar；任一步失败 fail-closed。

### 21.7 CLI 与退出码

- `data forget` / `data prune` 新增 `Mode::Data`，不进入 provider/agent 装配；可离线运行。
- 文本输出逐 store 一行；JSON 报告包含 `operation_id`、selector、status、per-store receipts、deleted rows/bytes、skipped/failed detail。
- 退出码：`0` 全部完成或 dry-run 计划成功；`1` 拒绝/部分失败/需要重跑；`2` 参数、I/O、schema、路径或 ACP 状态错误。
- 不输出记忆正文、prompt、工具参数或 artifact 内容。

### 21.8 兼容性与迁移

- 事件库 schema 3 → 4：read-write open 在一个事务内新增表/trigger 并更新 `user_version`；失败回滚。`open_audit` 对 schema 3 返回 `SchemaTooOld`，提示先 read-write open。
- memory/skills DB schema 不变；新增 bulk soft-delete 方法使用现有 `deleted_at` trigger。
- trace schema 4、`trace prune`/`trace forget` 行为不变；`data forget --session` 内部调用 `trace forget`，不复制其 tombstone 逻辑。
- 不新增第三方依赖；不修改 `jessica-core`/engine 公共 API。

### 21.9 测试矩阵

- 真实 event/memory/skills/ACP 存储：一个 session 跨五类存储写入后 `data forget --dry-run` 不写、真实删除后每类消失、trace tombstone 与 receipts 可读。
- 重跑幂等：第二次删除全部 `already_absent`，无重复 tombstone；`--operation` 复用 receipt。
- 拒绝路径：open turn、shared session、active skill job、空/多个 selector、无 `--yes`、空 reason、ACP state_dir 不可用。
- 部分失败注入：memory/skills/ACP 之一失败时 trace 保留、退出 1、receipt 标记 failed；修复后重跑完成。
- 保留路径：`data prune` 跳过活动 job/open session；memory/skills 软删除仍可被审计；ACP 索引删除不影响事件库。
- artifact：digest 不匹配、symlink、越界路径、缺失文件均 fail-closed；显式删除 data+sidecar 幂等。
- receipt：append-only trigger 拒绝 UPDATE/DELETE；0600；JSON/text 不含正文。
- schema 3→4 迁移、audit 拒绝旧 schema、迁移失败回滚。

### 21.10 v0.19.0 候选

- artifact 引用索引（digest + session/turn）与 session 级 artifact 删除。
- receipt 的 retention/归档策略。
- ACP 跨进程锁或 live 检测。
- 自动后台 retention/GC（需明确默认关闭与审计语义）。

---

## 22. 审计完整性与负证据（v0.19.0）

> 22.1–22.7 已于 v0.19.0 落地（`trace audit`、detached turn-set manifest、原子 bundle/manifest 导出与测试）；22.8 是后续候选，不进入 v0.20.0。目标是在不改 trace schema 4、bundle v1/v2/v3、`jessica-core` / `jessica-engine` 公共 API 的前提下，让“证据集合是否完整”也成为可检查、可外部锚定的事实。

### 22.1 目标与非目标

目标：

- 只读发现 head、trace 事件、chain 之间的不一致，尤其是被 `trace_heads` 漏索引的孤儿事件；
- 为 `trace export --all` 生成 detached turn-set manifest，使验证者能发现 bundle 遗漏或多出 turn；
- 让 bundle 与 manifest 的写入原子化，进程崩溃不会留下可被误验证的部分文件。

非目标：

- 不修复孤儿行、不重建 head、不迁移 schema；
- 不提供 Merkle inclusion/omission proof；manifest 只把“排序后的 turn 集合”锚定到外部记录；
- 不改变 `trace verify` / `trace digest` / `trace export` 现有枚举语义；`--all` 仍按 head 枚举；
- 不做脱敏、内容裁剪、自动删除或 receipt retention；
- 不把 manifest 纳入 bundle v4 或签名 envelope；manifest 是独立锚点，仍可用外部摘要/签名工具保护。

### 22.2 术语与不一致分类

| 术语 | 定义 |
| --- | --- |
| live turn | `trace_heads` 中存在的 turn |
| orphan events | `trace_events` 中出现、但 `trace_heads` 没有对应行的 turn |
| head without events | `trace_heads` 有行、但 `trace_events` 没有该 turn 的任何事件 |
| missing chain | `trace_events` 的 `(turn_id, seq)` 没有对应 `trace_chain` 行 |
| chain without events | `trace_chain` 有行、但 `trace_events` 没有对应事件 |
| head sequence mismatch | head 的 `last_seq` 不等于该 turn 的最大事件 seq，或 `closed` 与 `turn_ended` 不一致 |

`trace_events` / `trace_chain` 仍是 append-only；审计只读，不触发任何 migration、repair 或 delete trigger。tombstone 是合法删除状态：tombstoned turn 不应同时存在 live head 或 live events；若存在，审计报告 `tombstone_conflict`。

### 22.3 `trace audit`

```text
jessica --config <path> trace audit [--turn <turn_id>] [--json]
```

- 默认扫描全库；`--turn` 只报告该 turn 相关的 head/events/chain 不一致，但仍会检查该 turn 是否被 tombstone。
- 打开方式与 `trace verify` 一致：`EventStore::open_audit`，只读；存在 pending WAL 时使用 v0.16 的 in-memory audit snapshot。审计绝不创建、迁移或 checkpoint 数据库。
- 查询按 turn 聚合：
  - 所有 `trace_heads` 的 turn；
  - `SELECT DISTINCT turn_id FROM trace_events`；
  - `SELECT DISTINCT turn_id FROM trace_chain`；
  - 每个 turn 的 `MAX(seq)`、事件数、chain 数、head `last_seq`/`closed`；
  - `trace_tombstones` 的 turn。
- 输出按 turn id 排序；每个 finding 包含 kind、turn id、可选 seq 范围、计数和稳定消息；不包含 payload、prompt、工具参数或文件内容。
- JSON 报告 `report_version: 1`，包含 `summary`（heads、live、orphan_event_turns、head_without_events、missing_chain_rows、chain_without_events、head_mismatches、tombstone_conflicts）与 `findings[]`。
- 退出码：`0` 无不一致；`1` 发现不一致；`2` 操作错误（存储不可读、schema 过期、参数错误）。`--json` 不改变退出码。
- 审计结果不能用于自动修复；发现孤儿行后由用户决定是否单开修复 Task。

### 22.4 Turn-set manifest

`jessica.trace.turnset.v1` digest 的 canonical 输入：

```text
"jessica.trace.turnset.v1" || 0x00
  || u32_be(live_count)
  || for each live turn in ascending turn_id:
       field(turn_id) || field(digest)
  || u32_be(tombstone_count)
  || for each tombstone in ascending turn_id:
       field(turn_id) || field(kind) || field(original_digest)
```

`field(value) = u32_be(len(value)) || value`，所有字符串为 UTF-8；digest 为 64 lowercase hex。manifest 文件（`jessica.trace.manifest.v1`，0600）：

```json
{
  "schema_version": 1,
  "format": "jessica.trace.manifest.v1",
  "created_at": "RFC3339",
  "selection": "all",
  "bundle_aggregate_digest": "…",
  "turns": [{"turn_id": "…", "digest": "…"}],
  "tombstones": [{"turn_id": "…", "kind": "pruned", "original_digest": "…"}],
  "turn_set_digest": "…"
}
```

- 只包含 turn id、digest、tombstone 元数据和时间；不包含 trace payload、legacy 行或内容。
- `trace export --all --manifest <path>` 在写 bundle 的同时写 manifest；manifest 的 `bundle_aggregate_digest` 必须等于本次 bundle 的 aggregate，`turn_set_digest` 覆盖 live turns 与 tombstones。
- `--manifest` 只允许与 `--all` 组合；`--turn` 继续使用现有 `--expect`/digest 锚定。
- 旧 bundle（v1/v2/v3）仍可读；manifest 是 detached 文件，不改变 bundle 格式或版本。签名 bundle v3 的签名不覆盖 manifest；需要时由外部记录 `turn_set_digest` 或用独立签名工具保护 manifest。
- `verify-bundle --manifest <path>`：
  - 解析并校验 manifest schema/format、排序、重复 turn、digest 形状；
  - 重算 bundle 的 turn set，报告 missing/extra turn id；
  - 校验 bundle aggregate 等于 manifest 的 `bundle_aggregate_digest`；
  - 重算 `turn_set_digest` 并与 manifest 比较；
  - 任何不一致使 bundle verification 失败并退出非 0；manifest 格式错误属于操作错误 `2`，集合不一致属于验证失败 `1`。

### 22.5 原子导出

bundle 与 manifest 都使用同目录临时文件：

1. 目标目录必须存在；临时名 `.<name>.tmp-<pid>-<nanos>` 使用 `create_new`，Unix mode 0600；
2. 写入全部字节，`sync_all`，关闭；
3. `rename` 覆盖目标；失败删除临时文件；
4. Unix 上对父目录 `fsync`，保证 rename 持久；
5. 目标路径若为 symlink，rename 会用文件替换链接本身，不写入链接目标；文档说明导出会替换路径。

现有 bundle 的“已有文件被替换”语义不变；失败时不得留下最终路径的部分文件。实现先发布 bundle，再发布 manifest；两者各自原子，但不是跨文件事务。manifest 失败时命令非 0，bundle 可能已发布；重新导出即可得到匹配的一对。极端崩溃下可能只留下其中一个文件，不会留下部分写入的文件。

### 22.6 兼容性与安全

- trace schema 4、事件库 schema 4、bundle v1/v2/v3、签名 envelope 均不变；不新增第三方 crate；不修改冻结公共 API。
- `trace audit` 只读，使用 audit 路径，不写 WAL；`--json` 报告不含内容。
- manifest 只含摘要与元数据；0600 权限沿用证据文件规则。
- `trace export` 的 stdout 摘要保持不变；新增 `manifest <path>` 一行（仅在使用 `--manifest` 时）。
- 旧 trace 的孤儿行不会被自动修复；审计只让它可见。

### 22.7 测试矩阵

- raw SQLite 构造：只有 events 的 orphan turn；只有 head 的 turn；缺 chain 行；chain 多出行；head last_seq 不一致；closed 与 turn_ended 不一致；tombstone 与 live head/events 冲突。
- `trace audit` 文本/JSON、`--turn`、退出码 0/1/2、pending WAL snapshot、只读不迁移。
- manifest round-trip：排序、重复 turn 拒绝、digest 形状、bundle aggregate 绑定。
- 遗漏/额外 turn：删除 bundle 中一个 turn、插入额外 turn，`verify-bundle --manifest` 均报告具体 turn id。
- 旧 bundle v1/v2/v3 + manifest 验证；签名 v3 bundle 不影响 manifest 校验。
- 原子写：写入中途失败/rename 失败注入，最终路径不存在或保持旧内容，临时文件清理；权限 0600。
- 文档与 CLI usage。

### 22.8 后续候选

以下候选不进入 v0.20.0（v0.20.0 的主题是 Agent 命令执行，见第 23 节）：

- Merkle inclusion/omission proof 或 expected turn-set 服务端对照；
- manifest 纳入 bundle v4 与签名 envelope；
- trace/bundle 敏感字段报告与脱敏导出；
- data lifecycle 收尾（artifact ownership、ACP lock、operation resume）继续作为候选。

---

## 23. Agent 命令执行（v0.20.0）

> 23.1–23.9 已于 v0.20.0 落地：本地/ACP 双后端、`[tools.command]` 路由、`ToolCallContent::Terminal`、session 级终端清理与 ACP E2E。23.10 是后续候选。

### 23.1 目标与非目标

目标：

- 让 `bash` / `exec` 在合适的 profile 与新安装配置下可用，仍受 allowlist、approval、timeout、输出上限和结果管理约束；
- 在 ACP 客户端声明 `terminal` 能力时，把命令交给客户端终端执行，使命令在 Paseo 的 tool call 中可见；
- 客户端不支持时回退本地；`backend = "acp"` 不支持时结构化失败，不静默改变执行位置；
- cancel、timeout、`session/close`、`session/delete`、进程 shutdown 都 kill + release 终端；
- 不修改冻结公共 API，不改变 trace schema，不新增第三方 crate。

非目标：

- 交互式 PTY / stdin 输入（ACP v1 `terminal/*` 没有写入 stdin 的方法）；
- 后台终端、跨 turn 重连、终端持久化；
- cgroup 级 per-tree 资源统计与通用 seccomp 加固（后续事项）；
- HTTP/SSE MCP、ACP v2、client `fs/*`；
- 斜杠命令系统（包括 `/compact`）。

### 23.2 架构

```text
模型
  └─ bash / exec（schema、policy、approval、trace 不变）
       └─ CommandRunner
            ├─ LocalCommandRunner
            │    └─ jessica-harness supervisor
            │       （清空环境、allowlist、timeout、输出上限、OS 隔离策略）
            └─ AcpTerminalCommandRunner
                 └─ terminal/create / wait_for_exit / output / kill / release
```

`jessica-tools` 的 `CommandRunner` 仍是唯一执行契约。新增/调整：

- `CommandRequest` 增加 `call_id: Option<String>`，让 ACP 后端把终端挂到正确的 tool call；
- `BashTool` 不再直接持有 `tokio::process::Command`，改为必须注入 `Arc<dyn CommandRunner>`；缺少 runner 时 fail-closed，不再保留生产直接 spawn 旁路；
- `BashTool` / `ExecTool` 实现 `Tool::execute_with_call`，把 call id 传入 `CommandRequest`；
- `CommandOutput` 增加归一化退出信息：`exit_code: Option<i32>`、`signal: Option<String>`、`merged: bool`；本地 runner 继续携带 `ExitStatus`；
- 结果格式保持现有 `bash` 文本与 `exec` JSON 形状；ACP 合并流在结果中标记。

### 23.3 路由与配置

```toml
[tools.bash]
enabled = true
sandbox = "process"         # process | isolated; isolated raises shared mode

[command_isolation]
mode = "process"            # process | isolated
network = false             # isolated 默认禁网，true 显式放开
writable_roots = []         # 额外可写目录，相对 workspace root

[tools.command]
backend = "auto"            # auto | local | acp
max_terminals_per_session = 4
```

语义：

- `auto`：ACP 客户端声明 `terminal`，且当前工具是 `bash` / `exec` → ACP 终端；否则本地；
- `local`：始终在 Jessica 进程内执行；
- `acp`：强制 ACP 终端；客户端不支持时返回结构化工具错误，不回退；
- `bash` 的 `enabled` 门控仍然有效；`exec` 仍需加入 `policy.allowed_tools`；
- `backend` 可热加载，下一 turn 生效；ACP 能力在 `initialize` 时固定；
- 子 Agent 一律使用本地后端，不继承 ACP 终端路由；
- `isolated` 模式要求本地 OS 边界，因此拒绝外部 ACP 终端 runner 并 fail-closed。

默认值：

- 代码默认 `backend = "local"`，保持向后兼容；
- 新安装生成的 `harness.toml` 使用 `backend = "auto"` 并启用 `[tools.bash]`；
- 已有配置不重写；
- `safe` preset 仍只暴露只读工具；`exec` 不加入默认 allowlist。

### 23.4 本地后端

本地命令继续由 `jessica-harness` supervisor 执行：

- `bash` 使用 `bash -c <command>`，`stdin = null`，经注入的 `HarnessCommandRunner` 执行；
- `exec` 直接启动 program + args，不经 shell；
- 环境先清空，再按 allowlist 传入；
- `cwd` canonical，限制在 turn workspace root；
- timeout、stdout/stderr 上限、结果大小上限由现有预算控制；
- 非零退出是“命令已执行但失败”，不是 spawn 错误。

`[command_isolation] mode = "process"` 保持兼容行为，`kill_on_drop` 只终止直接子进程，明确不是安全沙箱。`mode = "isolated"` 在 Linux 上启用独立 session/进程组、`SIGTERM`→宽限→`SIGKILL` 树清理、rlimits、`no_new_privs`、Landlock 文件系统边界、默认网络拒绝与专用 `TMPDIR`；不满足能力预检时返回结构化 `IsolationUnavailable`，不静默降级。`network = true` 显式放开网络，`writable_roots` 只能额外放开经过保护路径校验的目录。

### 23.5 ACP 终端后端

Paseo 的 ACP client 已声明：

```js
BASE_ACP_CLIENT_CAPABILITIES = {
  fs: { readTextFile: false, writeTextFile: false },
  terminal: true,
}
```

并实现 `terminal/create`、`terminal/output`、`waitForTerminalExit`、`killTerminal`、`releaseTerminal`；终端进程是 Agent 进程的 sibling，继承 Paseo 的 launch env，而不是 Jessica 的运行时 env。

Jessica 侧新增 `AcpTerminalCommandRunner`：

1. `terminal/create`：
   - `command`：`bash` 或 `exec.program`；
   - `args`：`["-c", command]` 或 `exec.args`；
   - `cwd`：canonical turn root；
   - `env`：allowlist 中的变量与值；
   - `outputByteLimit`：`max_output_bytes`；
2. 发送 `tool_call_update`，content 为 `ToolCallContent::Terminal(terminal_id)`；
3. `terminal/wait_for_exit`，同时 select 超时与 cancel token；
4. `terminal/output` 取最终输出、`truncated`、`exitStatus`；
5. `terminal/release`；
6. 映射为 `CommandOutput`；超时/取消先 `terminal/kill` 再 release。

`TerminalRegistry` 按 ACP session 维护终端：

- 每 session 默认最多 4 个并发终端；
- `session/cancel`、`session/close`、`session/delete`、进程 shutdown 遍历并 kill + release；
- 传输失败时清理尽力而为，记录 `tracing::warn`，不 panic；
- 终端 id 是客户端临时标识，不写入 trace。

限制：

- ACP v1 terminal 没有 stdin，交互式命令会挂起直到 timeout；文档明确；
- 输出由客户端合并 stdout/stderr，并从开头截断；结果标记 `merged` / `truncated`；
- `exitStatus.exitCode` 为 `null` 时记录 signal；无法还原为本地 `ExitStatus` 时使用归一化 `exit_code`；
- 命令超时、客户端错误、未知 terminal 都返回结构化 `ToolResult` 错误。

### 23.6 终端可见性

创建终端后发送：

```rust
ToolCallUpdateFields::new()
    .status(ToolCallStatus::InProgress)
    .content(vec![ToolCallContent::Terminal(Terminal::new(terminal_id))])
```

Paseo 把 `terminalId` 映射到自己的终端面板，用户能看到实时输出。该更新必须：

- 在 `ToolCallStarted` 之后；
- 在 `terminal/release` 之前；
- 与现有 update writer 的 FIFO 顺序一致；
- 不替代最终 `ToolCallFinished` 的文本结果。

### 23.7 安全与信任边界

本地后端：

- 清空环境，只传 allowlist；
- `cwd` canonical，拒绝 workspace 外路径；
- timeout、输出上限、结果大小上限；
- approval + policy v2；
- `bash` 命令字符串不解析；`exec` 的 program/args 可供 policy 匹配。

ACP 终端后端：

- 命令由客户端执行，Jessica 不能保证客户端的环境隔离；
- Paseo 的终端继承 Paseo launch env，而不是 Jessica 运行时 env；
- 如果 Paseo launch env 包含凭据，命令可以看到；
- 因此要求 OS 隔离时必须使用 `backend = "local"` 且配置 `command_isolation.mode = "isolated"`；`isolated` 会拒绝外部 ACP 终端 runner，`auto` / `acp` 明确接受客户端信任边界；
- `bash` / `exec` 的审批仍在终端创建前完成；拒绝或取消时不会创建终端；
- 终端输出受 `outputByteLimit` 限制；token id 不写入 trace；
- 不在日志、错误或 trace 中记录环境变量值或客户端凭据。

### 23.8 证据与兼容性

- 不新增 trace 事件；trace schema 4 不变；
- 不改变 `jessica-core` / `jessica-engine` 公共 API；
- 工具调用参数与结果已经记录 command/args/output，足以审计；
- `tool_call_update` 中的 terminal 内容只属于 ACP 协议，不进入事件库；
- `trace verify`、`trace verify --replay`、bundle、signature、audit 不回归；
- 不新增第三方 crate；ACP v1 的 `terminal/*` 由现有 `agent-client-protocol` crate 提供。

### 23.9 测试矩阵

本地：

- `bash` 未启用：不可见，调用无副作用；
- 启用：stdout/stderr、非零退出、timeout、输出上限；
- env 过滤与 cwd 逃逸；
- policy deny / approval deny；
- `exec` argv 不经 shell；
- trace verify/replay 不回归。

ACP（fake client）：

- `initialize` 声明 `terminal: true`；
- `terminal/create` 的 command/args/cwd/env/outputByteLimit 正确；
- 收到 `ToolCallContent::Terminal`；
- wait → output → release 顺序正确；
- cancel / timeout → kill + release；
- close / delete / shutdown 清理全部终端；
- `terminal: false`：`auto` 回退本地，`acp` 返回错误；
- 客户端错误、未知 terminal、输出截断；
- 子 Agent 使用本地后端；
- 多 session 并发终端互不干扰。

Paseo：

- 命令终端可见、审批可拒绝、cancel 可终止；
- 退出码与输出截断；
- 检查 env 中是否出现不应出现的凭据，记录实际结果。

### 23.10 后续候选

- cgroup 级 per-tree 资源统计与通用 seccomp 加固；
- PTY / stdin 输入（需要 ACP 协议或客户端扩展）；
- 后台终端与跨 turn 重连；
- 终端输出流式进入模型（需要 tool progress 事件）；
- 斜杠命令系统（独立主题）。

---

## 24. 结论

Jessica 的架构可以概括为五层同心边界：

```text
外层：CLI / ACP / 子命令
  └─ 组合根：配置、provider、存储、终端/协议输出
      └─ 受治理 turn：jessica-engine（ports + 治理顺序 + journal/pump）
          └─ 内核：AgentLoop 只做确定性循环并产生结构化事件
              └─ 契约：jessica-core 冻结
```

它的关键不是“让模型更强”，而是让**每一次能力调用都可解释、可阻断、可追责、可复现**：

- 工具是否可见，由宿主交集决定；
- 工具是否可执行，由 policy + approval 决定；
- 执行多长时间、产生多大结果，由预算和 supervisor 决定；
- 发生过什么，由事件流和 trace 链证明；
- 能不能重新得到同样结果，由 deterministic replay 证明。

这也是 Jessica 与普通 Agent 框架最本质的区别：**模型输出只是输入，运行轨迹才是事实。**
