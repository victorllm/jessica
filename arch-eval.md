# Jessica 架构评估（软件工程最佳实践视角）

> 评估日期：2026-12-29  
> 评估方式：基于仓库源码、`Cargo.toml`、`cargo tree`、CI 配置及 `Arch.md` / `DESIGN.md` / `CLAUDE.md` 的静态架构评审。
>
> **状态说明（2026-12-30）**：本文是针对 v0.20.1 时点的架构评估。v0.21.0 已通过 ADR-0001–0005 落地控制面/观察面分离、生产者侧 journal 与持久化批处理、事件契约解耦与 trace schema v5、CLI 领域能力库化（16 个 workspace 成员）、结构化日志/运行指标/依赖边界与供应链审计，以及 fail-closed 的 Linux OS 命令隔离。当前实现以 `Arch.md`、`CLAUDE.md` 和 `docs/adr/` 为准；本文保留为问题诊断与演进依据。

## 总体判断

Jessica 本质上是**分层模块化单体 + Ports & Adapters（六边形边界）+ 事件溯源 + 装饰器治理链**。它的设计目标非常明确：确定性、可审计、fail-closed，而不是追求吞吐或框架通用性。

如果目标是“单进程、安全与证据优先的 Agent Runtime”，这套架构在 Agent 框架中属于**偏严谨、工程化程度较高**的一类；但若未来要演进为多租户服务、高并发 daemon 或可供第三方嵌入的 SDK，当前有几处结构性约束会变成瓶颈。

## 主要优势

1. **依赖方向清晰，契约层与实现层分离较好**
   - `jessica-core` 无内部依赖，只放类型和 Trait；`jessica-engine` 只依赖 core/runtime/harness/memory；`jessica-cli` 作为组合根依赖所有实现层。`cargo tree -p jessica-engine` 与文档一致。
   - 引擎通过 `ToolProvider`、`TraceStore`、`MemoryPort`、`SkillPort`、`ToolPermissionGate` 等端口接收宿主能力，并用 `EngineBuilder` 禁止传入预装配的 `Harness`/`ToolRegistry`，从结构上防止绕过治理。
   - 这满足依赖倒置和高层策略不依赖低层实现的原则，也让核心行为可以用 mock/脚本化 provider 测试。

2. **治理链显式、顺序固定、默认拒绝**
   - 工具暴露由“来源 ∩ allowlist ∩ profile ∩ 启用开关”决定；执行前依次经过参数大小、allowlist、PolicyV2、审批、超时、结果管理、结果大小检查。
   - 审批等待不计入工具超时、审批事件无法持久化时不执行工具、策略解析失败 fail-closed、日志不包含凭据等细节都体现了较强的安全设计意识。
   - 相比“工具自己声明权限”的常见 Agent 框架，宿主拥有工具语义和 descriptor 是很重要的正确决策。

3. **证据链与持久化不变量设计得比较扎实**
   - `TurnJournal` 位于生产者路径而不是有损广播之后：有界队列施加背压，事件先持久化再广播。
   - legacy 事件与 trace 条目在同一 SQLite 事务提交，成功轮次以 `turn_ended` 持久化确认作为边界；失败返回 `TraceIncomplete`，不会产生“看似成功但不完整”的轨迹。
   - trace 有 schema version、哈希链、离线 bundle、外部签名和确定性 replay，形成比较完整的证据生命周期。

4. **确定性与可测试性较好**
   - `AgentLoop`、guard、replay 尽量不读宿主时钟、不依赖随机数；工具和 schema 按稳定顺序排列。
   - 测试规模较大，约有 1300+ 个 `#[test]`，并包含大量端到端、故障注入、损坏 trace、权限拒绝、恢复和重放测试。整体上比只靠单元测试的 Agent 项目更可靠。

5. **安全隔离有明确分层**
   - WASM 沙箱有 fuel、epoch 超时、内存/table/instance 限制，默认无网络、无宿主目录，只支持只读目录授权，并且每次调用实例化新模块。
   - bash/exec 从空环境开始、过滤凭据、受 supervisor 超时和输出上限约束；文件工具做工作区 canonicalize 和边界检查。

6. **工程纪律与文档意识强**
   - 使用 `thiserror` 结构化错误，源码中没有 `unsafe`，主要库 crate 启用 `#![deny(missing_docs)]`；CI 运行 fmt、clippy `-D warnings` 和全量测试。
   - `Arch.md` 把系统定位、依赖规则、威胁模型、已知限制、源码索引都写了出来，这种架构文档在同类项目中并不常见。

## 主要劣势与风险

### 1. 控制面和观察面混在一条有损广播通道上，存在结构性竞态

这是最值得优先处理的问题。

- `EventPump` 名义上是观察者，但它在 `ToolCallStarted` 事件上执行 `harness.check_guards`，并通过 `governance.trip` 取消会话，实际上参与了控制决策。
- `AgentLoop` 发出 `ToolCallStarted` 后**不会等待 pump 处理完 guard**，而是立即执行工具。也就是说，stuck guard 或未来新增的 guard 并不是工具执行前的同步门禁，而是依赖调度时序的异步检查。
- 广播通道是有界且有损的；如果 pump 落后，guard 检查点可能丢失。没有持久化时 `EnginePumpIntegrity` 只标记 `lagged` 并继续，轮次仍可能完成。
- 更具体地，`EventPump::handle` 在 `ToolCallFinished` 中直接 `await harness.run_sensors`。外部命令传感器可能运行数秒；在此期间 pump 不消费广播，后续流式事件可能把 1024 容量撑满并触发 lag。开启持久化时，`TurnJournal` 会把 lag 记为完整性失败，于是**一个本应不改变轮次结果的慢传感器，可能导致整个轮次 `TraceIncomplete`**。

建议把“必须阻断执行的 guard”全部收口到 `AgentLoop`/`GovernedTool` 的同步前置路径，pump 只负责渲染、投影和异步观察；传感器移到独立任务或有界队列，不能占用事件消费热路径。

### 2. 过早冻结公共 API，已产生旁路状态和“双真相”

- `CLAUDE.md` 把 `jessica-core` 和 `jessica-engine` 的公共 API 完全冻结，但系统仍在快速增加能力。
- 典型代价是 `jessica-memory/src/skill_jobs.rs` 明确写的 Plan B：技能任务状态不进入 `AgentEvent`，`events.db` 和 `skills.db` 是两个真相来源；resume 幂等性依赖可变的 `skills.db`，replay 无法重建 job 状态，并留下 `TODO(reconciliation)`。
- `AgentEvent` 同时承担运行时控制事件、持久化审计事件、UI/ACP 更新和 replay 输入的角色，被约 29 个源码文件直接匹配。新增一个 `ContextCompressed` 变体就波及 core、engine 的 journal/pump/recorder/replay、harness、memory 的 trace_store、CLI 的 trace_verify/trace_replay/acp_events 等多处。
- Rust 的穷尽匹配提供类型安全，但这里也带来了明显的**变更放大**：每增加一种事件，都需要同步修改验证器、重放器、存储投影和协议适配器。

建议把稳定边界缩小到真正的对外入口，事件契约采用更可扩展的版本化载荷，或者拆成“运行时内部事件 / 审计事件 / UI 事件”三层模型；同时尽量把技能任务状态纳入事件流，或明确它不属于可重建范围。

### 3. `jessica-cli` 实际上是应用单体，而不是薄适配器

- `jessica-cli/src` 约 3.9 万行（含内联测试），承担了配置解析、ACP、MCP、trace 验证、bundle、签名、数据生命周期、技能 worker、热重载、策略模拟等大量领域逻辑，而且只有二进制入口，没有 `lib.rs`，外部无法复用这些能力。
- `trace_verify.rs` 生产代码约 3100 行，其中 `verify_entries` 一个函数就约 1500 行；`main.rs` 是手写参数解析器，约 2000 行解析逻辑。增加一个子命令要改多个解析、帮助和校验位置。
- `jessica-harness` 也混合了 guards、policy、hooks、sensors、skills 蒸馏、技能 worker 和进程 supervisor；`jessica-memory` 混合了事件存储、trace chain、审计、分层记忆、向量/FTS、技能库和任务队列。它们更像“按技术层打包”，而不是按业务边界划分，内聚性一般。

建议至少把可复用的证据/审计、ACP、MCP、配置和技能子系统抽成库 crate，把 `jessica-cli` 收缩为薄组合根；同时按用例拆分超大函数和超大模块。

### 4. 持久化写放大与并发/背压不均衡

- `TurnJournal` 的 writer 每收到一个 `Trace` 命令就调用一次 `record_traced`，而 `EventStore::append_traced` 每次都会开启独立 SQLite 事务；`synchronous = FULL` 意味着每次提交都会 fsync。
- 流式响应中的每个 `ModelDelta` 都可能触发一次事务和 fsync，且所有轮次、所有 ACP 会话共用一个 writer 和一把 `EventStore` 锁。正确性和耐久性很强，但在多会话、长流式输出场景下会有明显吞吐和尾延迟压力。
- 输出侧背压策略不统一：journal 是有界队列，而 ACP 的更新通道使用 `mpsc::unbounded_channel()`，慢客户端可能造成无界内存积压。
- WASM 每次调用使用 `spawn_blocking`、额外启动一个 watchdog 线程，并通过 per-tool `Mutex` 串行化同一工具的调用。安全上保守，但并发成本和线程创建成本较高。

建议在 `TurnJournal`/存储层实现 group commit 或批量事务，或对 `ModelDelta` 做合并后再持久化，同时保留 `turn_ended` 的确认边界；ACP 改为有界队列并定义溢出/断连策略；WASM 使用引擎级的共享超时驱动而不是每次调用新建线程。

### 5. 可观测性没有闭环，架构约束也缺少自动检查

- 库代码大量使用 `tracing`，但整个仓库没有任何 `tracing_subscriber` 初始化；CLI 中这些 `tracing::warn!`/`tracing::error!` 实际不会输出，只能依赖零散的 `eprintln!`，诊断策略不统一。
- CI 只跑 fmt/clippy/test，没有自动断言 crate 依赖规则，也没有 `cargo-deny`/`cargo-audit`、覆盖率或架构测试。文档里明确写了“engine 不得依赖 providers/tools/sandbox”，但这目前主要靠人工遵守。
- 缺少对 journal 队列深度、广播 lag、fsync 延迟、工具超时、ACP 连接数等运行指标的观测。

建议在 CLI 启动时提供 ACP 安全的 stderr 结构化日志配置，并用 `cargo metadata`/`xtask` 把依赖方向固化成 CI 检查；同时补上 `#![forbid(unsafe_code)]` 和供应链审计。

### 6. 事件溯源是局部的，多存储一致性依赖“尽力而为”

- `events.db`、`memory.db`、`skills.db`、artifact 文件系统、ACP JSON 索引之间没有跨存储事务，事件日志也不能重建全部系统状态。
- 记忆和技能后处理是 fail-open；ACP 的 turn index 在轮次提交后写入，失败只告警并从旧 turn 回退；skill job 状态明确不是事件流的物化视图。
- 这不一定违背当前产品目标，但意味着“事件溯源”只覆盖**轮次证据**，而不是整个系统的所有状态。架构文档应把这一边界定义得更明确，否则使用者容易误以为可以从 trace 重建一切。

### 7. 安全边界不对称

WASM 有较强沙箱，但 `bash`/`exec` 不是 OS 级安全沙箱，且没有进程组终止和 rlimit，超时后孙进程可能存活；文件工具采用 canonicalize 后再使用路径，仍有 TOCTOU 窗口；artifact 未加密，数据库拥有者可以重写并重算哈希链，必须依赖外部签名锚定。这些限制在 `Arch.md` 中已有说明，但从架构角度说明“能力最小化”在不同工具间并不一致，后续若面向不可信模型或共享宿主环境，需要补 seccomp/namespace、进程组清理、`openat2`/相对句柄解析等 OS 级防线。

## 建议的处理优先级

1. **P0：拆开控制面与观察面。** 所有会影响执行与否的 guard 必须同步发生在工具执行前；pump 只做投影/渲染；sensor 不阻塞事件消费。
2. **P0：优化持久化批处理与背压。** 在保持 `turn_ended` 耐久确认的前提下做 group commit，合并流式 delta；ACP 使用有界队列。
3. **P1：收窄冻结范围，降低事件契约耦合。** 把技能任务状态纳入事件流或明确一致性边界；避免 `AgentEvent` 一个枚举同时承担所有语义。
4. **P1：把 CLI 中的领域能力库化。** 抽取证据审计、ACP、MCP、配置等 crate，缩小 `jessica-cli`，拆分超大函数和 God module。
5. **P2：补工程治理与运维能力。** 自动依赖边界检查、日志订阅器、运行指标、依赖审计和 OS 级命令隔离。

## 结论

Jessica 的架构优势集中在**边界意识、治理顺序、证据链和安全默认值**，适合“可信度优先于吞吐”的 Agent 运行时。当前主要问题不是方向错误，而是几个关键机制在实现层面发生了耦合：观察者承担了控制职责、早期冻结催生了旁路状态、CLI 吸收了过多领域逻辑、持久化与背压策略不一致。把这些问题收敛后，这套架构会同时具备更强的演进能力和生产可运维性。
