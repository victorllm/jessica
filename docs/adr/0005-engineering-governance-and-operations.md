# ADR-0005: 补工程治理与运维能力

- **状态**：Accepted
- **日期**：2026-12-29
- **决策者**：Jessica maintainers
- **相关文档**：`docs/Arch.md`、`CLAUDE.md`、`docs/adr/0003-narrow-freeze-scope-and-event-contract-decoupling.md`、`docs/adr/0004-library-ize-cli-domain-capabilities.md`
- **实施顺序**：自动依赖边界检查 → 日志订阅器 → 运行指标 → 依赖审计 → OS 隔离基础 → OS 隔离文件系统与网络
- **实现状态**：Slice 0–5 已完成（2026-12-30）

## 背景

ADR-0004 完成 CLI 领域能力库化后，Jessica 已形成 14 个 workspace crate 的分层结构，但工程治理和运维能力仍停留在分散实现：

| 能力 | 现状 | 缺口 |
| --- | --- | --- |
| 依赖边界 | `jessica-cli/tests/architecture_boundaries.rs` 通过字符串匹配 `Cargo.toml` | 容易被格式变化绕过；未覆盖完整依赖矩阵、外部重依赖归属和 workspace 依赖继承规范；未接入 CI |
| 日志 | `jessica-engine`、`jessica-app`、`jessica-acp`、`jessica-harness`、`jessica-memory` 等已使用 `tracing` 宏 | CLI 未安装 subscriber；无格式、级别过滤、脱敏、文件/环形缓冲、动态调整能力；部分库路径仍直接 `eprintln!` / `println!` |
| 运行指标 | `JournalStats` 为 `pub(crate)`，`TraceTurnMetrics` 为局部统计 | 无统一 registry、标签规范、快照 API 和跨组件采集；队列深度、背压、ACP、技能任务、MCP、provider 重试等缺少统一观测 |
| 依赖审计 | 依赖集中在根 `Cargo.toml`，lockfile 已提交 | 无 advisory、license、ban、source 策略；无 CI 门禁；缺少新增依赖的审批闭环 |
| 命令隔离 | `jessica-harness::supervisor` 已实现空环境、环境变量 allowlist、deadline、输出上限和 `kill_on_drop` | 只终止直接子进程；无进程组清理、rlimits、`no_new_privs`、文件系统边界和网络隔离；`BashSandbox` 仅支持 `process` |

同时存在以下必须遵守的约束：

1. **A 级公共 API 冻结**：`jessica-core`、`jessica-engine` 的 A 级契约不可破坏，指标和日志只能旁路观测。
2. **ACP 协议纯净**：ACP 通过 stdio 传输 JSON-RPC，stdout 只能包含协议消息，任何日志都不得写入 stdout。
3. **依赖边界明确**：ADR-0004 规定 `jessica-config` 零内部依赖，`jessica-app` 不依赖 acp/cli，`jessica-acp` 不依赖 cli，`jessica-evidence` 不依赖 config/app/acp/cli。
4. **第三方依赖受控**：未经批准不得新增第三方 crate；治理工具不应污染运行时依赖。
5. **默认行为兼容**：现有配置和 `sandbox = "process"` 行为不能被破坏；更严格的隔离必须显式开启且 fail-closed。

P2 的目标是在不破坏控制面/观察面分离和现有协议的前提下，补齐自动门禁、可观测性、供应链审计和 OS 级命令隔离。

## 决策

### 1. 自动依赖边界检查

新增非发布 workspace 成员 `xtask`，作为架构治理命令入口。边界检查以 `cargo metadata --format-version 1 --no-deps --locked` 为唯一事实源，规则声明在仓库根目录的 `architecture.toml` 中，不再通过 `Cargo.toml` 字符串匹配推断依赖。

`cargo run -p xtask -- check-boundaries --locked` 检查以下规则：

- **workspace 内部依赖白名单**：默认拒绝新增边，只允许显式批准的依赖方向。
  - `jessica-core`、`jessica-config` 不得依赖其他 workspace crate。
  - `jessica-observability` 是中性叶子 crate，不得依赖任何领域 crate。
  - `jessica-mcp` 最多依赖 `jessica-core` 与中性指标原语 `jessica-observability`。
  - `jessica-evidence` 不依赖 `jessica-config`、`jessica-app`、`jessica-acp`、`jessica-cli`。
  - `jessica-acp` 不依赖 `jessica-cli`；其运行时依赖不包含 `jessica-config`（测试所需的 dev-only 边必须显式列入 `[internal.dev_allow]`）。
  - `jessica-app` 不依赖 `jessica-acp`、`jessica-cli`。
  - 任何非 `jessica-cli` crate 不得反向依赖 `jessica-cli`。
  - `jessica-engine` 不依赖 config/mcp/evidence/app/acp/cli/observability 的订阅器实现。
- **外部重依赖归属**：
  - `wasmtime` / `wasmtime-wasi` 仅 `jessica-sandbox`；
  - `reqwest` 仅 `jessica-providers`；
  - `rusqlite` 仅 `jessica-memory`；
  - `agent-client-protocol` 仅 `jessica-acp`；
  - `tracing-subscriber` 仅 `jessica-observability`（由组合根启用）或最终组合根；
  - `libc` 仅 `jessica-harness` 的隔离模块直接依赖。
- **依赖声明规范**：外部依赖必须通过根 `[workspace.dependencies]` 继承；禁止 git 依赖、通配版本和未经批准的 path 依赖。
- **基础卫生检查**：库 crate 禁止直接使用 `println!` / `print!` / `eprintln!` / `eprint!` 输出诊断信息；CLI 用户可见输出除外。`xtask` 扫描所有库 crate 的 `src/`；唯一例外是 `architecture.toml` 的 `[hygiene.allow_cli_output]` 中显式登记的 CLI 渲染文件。
- **失败输出**：违规报告必须包含违规 crate、manifest 路径、违反的规则和实际依赖边，便于本地修复。

接入方式：

- CI 增加独立 `architecture` job，先于或并行于 `checks` job 执行边界检查。
- 现有 `jessica-cli/tests/architecture_boundaries.rs` 迁移为调用 `xtask` 的规则引擎或删除，避免规则存在两份来源。
- 规则引擎本身需要单元测试，覆盖允许边、禁止边、外部依赖归属和 workspace 继承检查。

### 2. `jessica-observability` 与初始化边界

新增中性叶子 crate `jessica-observability`，不依赖任何 Jessica 领域 crate：

```text
jessica-observability/
  metrics/     # Counter、Gauge、Histogram、MetricsRegistry、MetricsSnapshot
  logging/     # LogSettings、sink、formatter、脱敏、ring buffer（subscriber feature）
```

职责划分：

- `jessica-config` 只定义 `[logging]` 和 `[metrics]` 的配置 schema，保持零内部依赖。
- `jessica-observability` 定义中性的 `LogSettings` / `MetricsSettings` 和运行时设施；由 `jessica-app` 或 `jessica-cli` 完成配置映射。
- 业务 crate 只使用 `tracing` 宏和注入的指标句柄；**库 crate 不安装全局 subscriber，不写 stdout，不直接打印用户可见文本**。
- 组合根（当前为 `jessica-cli`，未来独立服务入口同理）负责一次性初始化全局 subscriber 并持有指标 registry。
- `jessica-acp` 作为协议库保持无全局副作用；ACP 入口由 CLI 以仅 stderr/file 的 sink 初始化日志。

### 3. 日志订阅器

#### 3.1 配置模型

建议新增可选的 `[logging]` 配置节：

```toml
[logging]
level = "warn"          # error | warn | info | debug | trace
format = "auto"         # auto | pretty | json
sink = "stderr"         # stderr | file | ring
file = "/path/to/jessica.log"
ring_capacity = 1024
redact = true
file_max_bytes = 10485760
# filter = "jessica_acp=debug,jessica_engine=info"
```

语义：

- `format = "auto"`：TTY 使用 `pretty`，非 TTY 使用 JSONL。
- `sink` 枚举从设计上不包含 `stdout`，避免 ACP 协议污染。
- 文件 sink 只追加写入，达到 `file_max_bytes` 后轮转到单个 `.1` 备份；相对路径由组合根按工作区根解析。
- `ring` sink 使用有界内存环形缓冲，供测试、诊断或后续 UI 读取；不作为持久化日志。
- `level` 与 `filter`（tracing target 前缀指令，如 `jessica_acp=debug`）可热重载；`level` 作为未列出 target 的默认级别。格式、sink 和路径变更需要重启，热加载收到这类变更时返回明确错误或提示。

#### 3.2 结构化字段与脱敏

- 日志字段采用结构化键值，包含 `ts`、`level`、`target`、`session_id`、`turn_id`、`tool`、`duration_ms`、`error_kind` 等。
- 默认脱敏规则屏蔽 `authorization`、`api_key`、`token`、`password`、`secret`、`cookie`、`credential` 等字段名；清理 `Bearer ...` 形式的凭据和 URL 中的 userinfo。
- 默认不记录完整 prompt、工具参数、环境变量和命令参数；`debug`/`trace` 级别必须显式开启，且仍受脱敏层约束。
- 错误日志应优先记录结构化错误类型和上下文，不把原始服务响应体或秘密写入日志。

#### 3.3 ACP 输出约束

- ACP stdout 必须始终只包含 JSON-RPC 行。
- 增加集成测试：在开启 debug 日志和 stderr/file sink 的情况下运行 ACP，逐行解析 stdout，确认全部为合法 JSON-RPC；配置 ring sink 时 ACP 在启动前 fail-closed 且 stdout 为空。
- `jessica-acp` 库不得引用 `println!`、`eprintln!` 或安装全局 subscriber。

#### 3.4 迁移现有输出

- 将库 crate 中面向诊断的 `eprintln!` / `println!` 改为 `tracing` 事件或结构化错误。
- CLI 面向用户的正常输出保持 stdout；CLI 诊断信息使用 stderr 或日志。
- 配置 watcher 的变更通知继续通过 observer/事件返回，由 CLI 渲染，不在库内直接打印。

### 4. 运行指标

#### 4.1 核心模型

`jessica-observability::metrics` 提供轻量进程内指标设施：

- `MetricsRegistry`：可克隆 `Arc` 句柄，显式注入组件，不使用全局可变单例，便于测试隔离。
- 指标类型：
  - `Counter`：单调递增计数器（`AtomicU64`）；
  - `Gauge`：当前值（`AtomicI64`）；
  - `Histogram`：固定桶、总计数和总和，热路径无锁、无堆分配，统一记录毫秒耗时。
- `MetricsSnapshot`：按名称和标签确定性排序，可序列化为 JSON，并带 schema 版本。
- 默认提供 no-op recorder，未注入时保持原有行为且几乎无额外成本。

#### 4.2 标签与命名规范

- 指标名格式：`jessica_<subsystem>_<metric>[_unit]`；计数器以 `_total` 结尾，耗时以 `_ms` 结尾。
- 标签只允许静态、低基数维度，例如 `mode`、`outcome`、`tool`、`provider`、`error_kind`。
- 禁止将 session id、turn id、prompt、原始错误文本、用户输入或文件路径作为标签，防止基数爆炸和敏感信息泄漏；这些信息应进入结构化日志或 trace，而非指标标签。
- 对标签数量和值长度设置上限。

#### 4.3 首批指标覆盖

| 领域 | 指标示例 |
| --- | --- |
| Journal | `jessica_journal_commits_total`、`jessica_journal_commit_batch_size`、`jessica_journal_queue_depth`、`jessica_journal_backpressure_total`、`jessica_journal_commit_duration_ms` |
| ACP | `jessica_acp_sessions_active`、`jessica_acp_prompts_total`、`jessica_acp_prompt_duration_ms`、`jessica_acp_prompt_errors_total` |
| Skills | `jessica_skill_jobs_queued`、`jessica_skill_jobs_completed_total`、`jessica_skill_job_duration_ms` |
| MCP | `jessica_mcp_starts_total`、`jessica_mcp_start_failures_total`、`jessica_mcp_tool_calls_total` |
| Provider | `jessica_provider_requests_total`、`jessica_provider_retries_total`、`jessica_provider_failures_total` |
| Command/Sandbox | `jessica_command_runs_total`、`jessica_command_duration_ms`、`jessica_command_timeouts_total`、`jessica_sandbox_denials_total` |

#### 4.4 暴露方式与兼容性

- 进程内 API：`RuntimeManager::metrics_snapshot()` 返回序列化快照，供嵌入方、测试和 CLI 使用。
- CLI：新增可选 `[metrics]` 配置，`export = "none" | "file"`；选择 `file` 时按周期原子写 JSON 快照（临时文件 + rename），退出时写最终快照。
- ACP：不新增协议消息、不写 stdout；指标仅通过进程内快照、stderr 日志或文件导出。
- P2 不引入 Prometheus、OpenTelemetry 或 HTTP metrics 服务。
- 对 `jessica-engine` A 级公共 API 只做非破坏性、内部注入式观测；不改既有函数签名、事件契约和 trace schema。

### 5. 依赖审计

采用 `cargo-deny` 作为单一依赖审计门禁，配置根目录 `deny.toml`：

- **Advisories**：拒绝已知漏洞和被 yanked 的版本；unmaintained 默认拒绝，例外必须记录 owner、原因和到期时间。
- **Licenses**：基于当前实际依赖图生成并人工复核许可证 allowlist（如 MIT、Apache-2.0、BSD、ISC、Unicode、Zlib 等）；未列入的许可证使 CI 失败。
- **Bans**：禁止通配版本和 git 依赖；维护禁止引入清单；`multiple-versions` 采用 `deny` + 逐项复核的基线 `skip`，新增重复版本直接拒绝。
- **Sources**：仅允许 crates.io，拒绝未知 registry 和未知 git 源。

接入方式：

- 开发者本地运行 `cargo deny check`；可在 `xtask` 中封装命令。
- CI 增加 `audit` job，使用固定版本和校验和的 `cargo-deny` 二进制执行 `cargo deny check`。
- 审计基于 `Cargo.lock`，所有 CI cargo 命令继续使用 `--locked`，确保审计对象与构建对象一致。
- 首次引入时执行一次现状审计，将既有例外写入 `deny.toml` 并逐项复核；之后任何新增违规直接失败。
- 新增第三方 crate 的流程：更新 `Cargo.toml`、`deny.toml`、`architecture.toml`（如涉及边界）和审批记录，缺一不可。

### 6. OS 级命令隔离

#### 6.1 模式与配置

将现有 `BashSandbox` 扩展为共享的命令隔离模式：

- `process`：现有行为，保持默认；明确文档标注其不是安全沙箱。
- `isolated`：OS 强制隔离，显式开启，**fail-closed**；平台或内核能力不满足时拒绝启动或执行，绝不静默降级到 `process`。
- `container`：继续拒绝，留给后续独立设计。

建议新增共享 `[command_isolation]` 配置节，并保留 `[tools.bash].sandbox` 的兼容解析：

```toml
[command_isolation]
mode = "process"        # process | isolated
network = false         # isolated 模式下默认禁网
max_cpu_seconds = 10
max_memory_mb = 512
max_processes = 1024    # Linux RLIMIT_NPROC is per real UID, not per tree
max_open_files = 256
writable_roots = []     # 默认为当前工作目录和专用临时目录
```

规则：

- `BashTool`、`ExecTool`、`CommandSensor`、Acceptance check 和 delegation child 统一通过 `CommandRunner`/`IsolationPolicy` 执行，禁止绕过 supervisor 直接 spawn。
- 工具级配置只能收紧全局策略，不能放宽。
- 命令隔离策略和实际生效模式写入结构化 `tracing` 字段（`isolation_mode`、`error_kind`）和指标；按照不变量 2 不写入 A 级 `TracePayload` / `AgentEvent`，也不记录命令敏感参数。

#### 6.2 Linux 隔离分层

`isolated` 模式在 Linux 上由以下层次组成：

1. **进程生命周期**：子进程进入独立进程组/会话；超时、取消或 drop 时先向进程组发送 SIGTERM，宽限期后发送 SIGKILL，并回收子进程，防止后台孙进程逃逸。
2. **资源上限**：通过 `setrlimit` 限制 CPU 时间、地址空间、文件大小、打开文件数、进程数和 core dump。
   Linux `RLIMIT_NPROC` 按 real UID 统计该用户的全部进程和线程，而非单棵命令树；默认值取 1024 以避免常见多线程宿主误拒绝，cgroup v2 per-tree 统计留作后续事项。
3. **权限约束**：设置 `PR_SET_NO_NEW_PRIVS`；必要时降低运行权限，禁止通过 setuid 程序提权。
4. **文件系统边界**：优先使用 Landlock（非特权、无需 root，Linux 5.13+）。系统目录只读，仅配置的工作目录和专用临时目录可写；拒绝访问 `$HOME` 及 `~/.ssh`、`~/.aws`、`~/.config` 等凭据路径。
5. **网络边界**：`isolated` 默认禁网；仅在 OS 能力明确支持且配置显式允许时放开。
   实现说明：Landlock ABI 4 的网络规则只覆盖 TCP bind/connect；为补齐默认禁网，网络关闭时还会安装一个仅拦截 `socket(AF_INET)` / `socket(AF_INET6)` 创建的窄 seccomp 过滤器，不限制 `AF_UNIX` 或常规文件/进程 syscall。该过滤器不是通用 seccomp allowlist/deny-list，其他 seccomp 加固仍作为后续事项。
6. **后续加固**：seccomp deny-list、cgroup 资源统计与清理作为后续独立项，不在 P2 首版强制启用，避免破坏任意 CLI 工具兼容性。

#### 6.3 能力预检与平台矩阵

- 请求 `isolated` 时在启动阶段执行能力预检（Landlock ABI、进程组、rlimits、`no_new_privs`）；不满足最低要求时返回明确错误并拒绝启动。
- 实现要求：默认 `network = false` 需要 Linux 6.7+（Landlock ABI 4）与可用 seccomp；显式 `network = true` 仍需要 Landlock ABI 3+（Linux 6.2+）文件系统隔离。`isolated` 为每个命令创建 0700 专用临时目录并覆盖 `TMPDIR`，完成后清理；`/proc` 仅授予受监督进程自身的 `/proc/self`。
- 执行前再次检查策略可用性；运行期无法应用隔离层时返回结构化 `IsolationUnavailable` 错误，不降级执行。
- P2 完整支持 Linux；macOS 和 Windows 上请求 `isolated` 时明确返回“不支持”，`process` 模式继续可用。
- 文档必须说明 `isolated` 不是虚拟机或容器，不能防御内核漏洞和硬件侧信道。

### 7. 配置兼容与默认值

- 新增 `[logging]`、`[metrics]`、`[command_isolation]` 均为可选配置节，缺省行为保持兼容。
- 默认值：
  - 日志：`level = "warn"`、`format = "auto"`、`sink = "stderr"`、`redact = true`；
  - 指标：进程内采集开启，`export = "none"`；
  - 隔离：`mode = "process"`，`sandbox = "process"` 行为不变。
- `tools.bash.sandbox = "isolated"` 是显式 opt-in；`container` 继续在配置校验阶段被拒绝。
- 配置解析与跨字段校验在 `jessica-config` 完成；能力预检在运行装配阶段完成。

## 依赖与工具审批

接受本 ADR 同时记录以下三项引入已获批准：

1. `tracing-subscriber`：作为日志订阅器实现依赖，仅启用必要 features（建议 `fmt`、`json`、`reload`；`env-filter` 可选）。
2. `cargo-deny`：作为 CI/开发依赖审计工具，不进入 Jessica 运行时依赖。
3. `libc`：作为 `jessica-harness` OS 隔离模块的直接依赖（其版本已存在于 lockfile 的传递依赖中）。

除此之外，P2 不得引入其他未经批准的第三方 crate。OS 隔离中的 `unsafe` 代码限定在独立隔离模块内，必须包含 `// SAFETY:` 说明和专门测试。

## 不变量

1. **A 级 API 冻结不变**：不修改 `RuntimeEvent`、`EventEnvelope`、`TracePayload` 信封结构、`Engine::{run_turn_request, resume_turn}` 等 ADR-0003 A 级契约。
2. **控制面/观察面分离**：日志和指标不进入 `AgentEvent`、领域事件流或 trace schema，不参与状态机与恢复。
3. **ACP 协议纯净**：ACP stdout 只能包含 JSON-RPC；日志/指标永不写 stdout，也不新增 ACP 协议消息。
4. **治理不污染运行时**：`xtask`、`cargo-deny` 不进入运行时依赖；边界检查读取 `cargo metadata --locked`，审计读取 `Cargo.lock`。
5. **隔离 fail-closed**：请求 `isolated` 后不允许静默回退到 `process`；`process` 继续明确标注为非安全边界。
6. **默认兼容**：不改变现有 CLI 参数、JSON 报告、退出码、默认 sandbox 行为和 ACP 协议行为。
7. **逐片可验收**：每个 slice 独立通过仓库完整验收，禁止在同一 slice 混入无关行为变更。

## 考虑过的替代方案

### 继续用 `Cargo.toml` 字符串匹配做边界检查

拒绝。字符串匹配无法可靠处理多行表、别名、target 依赖和 workspace 继承，也容易因格式变化误判；`cargo metadata` 才能反映 Cargo 实际解析结果。

### 自定义最小 `tracing::Subscriber` 而不引入 `tracing-subscriber`

拒绝。虽然可避免一个新依赖，但需要自行实现 span/field 格式化、JSON、过滤、reload 和 writer 管理，维护成本和出错面远高于使用官方 tracing 生态实现。若审批未通过，才考虑降级为自定义实现并裁剪能力。

### 引入 Prometheus / OpenTelemetry SDK 和 HTTP metrics 端点

拒绝。P2 没有远程抓取需求，重型 SDK 会扩大依赖面和攻击面。先建立轻量 registry 和可序列化快照，保留未来适配器边界。

### 只使用 `cargo-audit` 而不使用 `cargo-deny`

不作为主方案。`cargo-audit` 只覆盖漏洞 advisory，无法统一处理许可证、ban 和 source 策略；`cargo-deny` 可覆盖四类检查。若组织已有 `cargo-audit` 流程，可作为补充而非替代。

### 通过外部 `bwrap` / 容器运行时实现 OS 隔离

拒绝作为 P2 主方案。外部工具引入宿主依赖、版本差异和 user namespace 限制，且容器运行时超出范围。采用进程内 Linux 原语（进程组、rlimits、`no_new_privs`、Landlock）更容易做能力探测和 fail-closed；`container` 模式保留为后续独立设计。

### 首版直接启用 seccomp allowlist

拒绝。任意 CLI 工具需要大量系统调用，allowlist 极易产生兼容性破坏；P2 先使用进程组 + rlimits + `no_new_privs` + Landlock 建立可靠边界，后续再评估 deny-list 式 seccomp 加固。

### 将默认 sandbox 直接改为 `isolated`

拒绝。会对现有用户在旧内核、非 Linux 平台和依赖宿主工具链的场景造成破坏。P2 采用显式 opt-in、启动预检和 fail-closed，待狗粮验证后再评估默认值。

## 实施切片

### Slice 0：自动依赖边界检查

- 新增非发布 workspace 成员 `xtask` 和根目录 `architecture.toml`。
- 实现基于 `cargo metadata --locked` 的内部依赖白名单、外部重依赖归属和 workspace 继承检查。
- 增加 CI `architecture` job；替换或收编现有字符串边界测试。
- 更新 `README.md` / `docs/Arch.md` 中的本地验收命令。
- 验收：本地与 CI 可运行；人为新增反向依赖、未继承外部依赖或越权重依赖均被准确拒绝；不增加运行时依赖。

### Slice 1：日志订阅器

- 新增 `jessica-observability` crate 骨架和日志模块；在 `jessica-config` 新增 `[logging]` schema。
- 实现 subscriber 初始化、级别/格式、stderr/file/ring sink、脱敏、ring buffer 和级别热重载。
- 在 `jessica-cli` 启动流程和 ACP 入口安装 subscriber；ACP 仅允许 stderr/file sink。
- 迁移库 crate 中的诊断性 `eprintln!` / `println!`。
- 验收：日志格式/过滤/脱敏/轮转/ring buffer 测试通过；假密钥不落盘；ACP stdout 纯净测试通过；完整 workspace 测试通过。

### Slice 2：运行指标

- 在 `jessica-observability` 实现 `MetricsRegistry`、Counter/Gauge/Histogram 和确定性快照。
- 新增 `[metrics]` 配置和 CLI 可选文件导出（原子写、周期快照、退出快照）。
- 为 journal、ACP、skills、MCP、provider、命令执行接入首批指标；在 `jessica-app` 暴露 `RuntimeManager::metrics_snapshot()`。
- 补充标签基数、并发安全、快照确定性和低开销测试。
- 验收：指标快照测试通过；不改变 ACP 协议和 A 级 API；现有测试与示例全部通过。

### Slice 3：依赖审计

- 新增 `deny.toml`，配置 advisories、licenses、bans 和 sources 策略。
- 运行现状审计并形成逐项复核的基线例外；提供本地运行命令和文档。
- 在 CI 增加固定版本校验的 `cargo-deny` job，使用 `--locked`。
- 验收：基线上 `cargo deny check` 通过；人为引入漏洞/禁用/错误许可证依赖时 CI 失败；依赖审批流程写入文档。

### Slice 4：OS 隔离基础

- 扩展配置模型为 `CommandIsolationMode`（`process` / `isolated`），新增共享 `[command_isolation]` 策略并保持 `[tools.bash].sandbox` 兼容。
- 所有命令执行路径统一收敛到共享 `CommandRunner` / `IsolationPolicy`。
- 实现进程组/会话、SIGTERM→SIGKILL 清理、rlimits、`no_new_privs`、能力预检和 fail-closed 错误。
- 增加隔离模式结构化 `tracing` 元数据与指标（不修改 A 级 trace schema）。
- 验收：后台子进程树随超时被清理；资源上限生效；不支持平台明确失败且不降级；`process` 模式回归测试通过。

### Slice 5：OS 隔离文件系统与网络

- 实现 Linux Landlock 文件系统策略：系统目录只读、仅工作目录和临时目录可写、拒绝凭据目录。
- 实现 `isolated` 默认禁网及显式允许策略（受 OS 能力约束）。
- 完善平台能力矩阵、配置校验、文档和 Linux 集成测试。
- 验收：子进程无法写工作区外路径、无法读取敏感凭据目录、默认无法联网；所有命令入口均受策略约束；完整验收通过。
- 实现状态（2026-12-30）：Linux Landlock 文件系统边界、`$HOME`/凭据路径拒绝、专用 `TMPDIR`、默认禁网、显式 `network = true`、Landlock ABI/seccomp 能力预检和集成测试已完成。
- 收口状态（2026-12-30）：ACP 入口拒绝内存 `ring` sink；库层打印卫生检查接入 `xtask` 与 CI，CLI console/审批提示移入组合根，`jessica-evidence` CLI trace 渲染文件显式列入 `[hygiene.allow_cli_output]`；`jessica-observability` 提供中性 `MetricsSettings`；补齐 `jessica_journal_commit_batch_size`；CI clippy 使用 `--locked`；Slice 4 的 trace 元数据按 `tracing` 字段与指标解释并与不变量 2 对齐。

## 验证方式

每个 slice 完成后运行仓库完整验收：

```bash
cargo fmt --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace
cargo run -p xtask -- check-boundaries --locked
cargo deny check
cargo tree -p jessica-engine --edges normal
cargo run -p jessica-engine --example governed_turn
```

P2 专项验证：

- 依赖边界：新增反向依赖、外部重依赖越权和直接版本声明均被 `xtask` 拒绝；CI 中同规则生效。
- 日志：JSONL/pretty 格式、级别过滤、热重载、ring buffer、脱敏、文件轮转测试；ACP stdout 只包含 JSON-RPC。
- 指标：确定性快照、标签基数限制、并发更新、journal/ACP/skills/MCP/provider/command 覆盖测试；无 A 级 API 破坏。
- 依赖审计：`cargo deny check` 基线与合成违规测试；lockfile 一致性。
- 命令隔离：Linux 集成测试覆盖进程树清理、超时、rlimits、文件系统逃逸拒绝、凭据目录拒绝、默认禁网和 fail-closed 预检。

## 后果

### 正面后果

- 依赖架构从“文档约定 + 易碎字符串测试”升级为 CI 强制门禁，能阻止 ADR-0004 后的边界回退。
- 日志和指标形成统一观察面，排查背压、ACP 会话、技能队列、provider 重试和命令超时不再依赖零散打印。
- 凭据脱敏和 ACP stdout 约束降低敏感信息泄漏与协议破坏风险。
- 供应链风险、许可证违规和未批准依赖在合入前被拦截。
- `isolated` 模式为执行不可信命令提供 OS 级边界，同时保留 `process` 兼容路径。

### 负面后果与风险

- 新增 `jessica-observability` crate 和 `xtask` 增加编译/维护成本，必须控制公共 API 规模和职责边界。
- 引入 `tracing-subscriber`、`cargo-deny` 和 `libc` 增加依赖与 CI 工具链维护；需要固定版本、定期更新和许可证/漏洞复核。
- 指标采集若标签设计不当可能产生高基数或热路径开销；必须坚持静态低基数标签并做基准测试。
- OS 隔离高度依赖内核能力，不同发行版和容器环境行为不同；fail-closed 可能导致用户配置 `isolated` 后无法启动，需要通过清晰错误信息和文档缓解。
- Landlock、rlimits 和 `no_new_privs` 不能防御内核漏洞、侧信道或所有逃逸方式，不能将其宣传为 VM/容器级隔离。
- ACP 与 CLI 的日志接入点是全局副作用，测试必须避免并行初始化冲突，并保持库层无全局状态。

## 后续事项

- 在轻量指标 registry 上评估可选 Prometheus/OpenTelemetry 适配器，不在 P2 引入。
- 评估 seccomp deny-list、cgroup v2 资源统计与清理，以及 macOS/Windows 隔离后端。
- 评估 `container` 沙箱模式与外部运行时集成，作为独立 ADR。
- 评估 SBOM 生成、日志采集转发和指标长期存储，作为运维增强项单独设计。
- 待 `isolated` 模式在真实工作负载中验证后，再评估是否提升为默认模式。
