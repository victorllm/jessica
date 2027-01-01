# Jessica 架构评估（v0.21.1 重新评估）

> 评估日期：2027-01-01
> 评估对象：Jessica workspace `v0.21.1`（2026-12-31 发布）
> 评估方式：基于 `Arch.md`、`docs/adr/0001`–`0005`、`architecture.toml`、`Cargo.toml`、主要 crate 源码与测试/CI 配置的静态架构评审。
> 与上次评估的关系：上一次评估完成于 2026-12-29（针对 `v0.20.1`）。本文件是针对当前版本的重新评估，取代旧结论；上次评估识别出的 P0–P2 主线问题已由 ADR-0001–0005 及 `v0.21.1` 的机械拆分处理。

## 总体判断

Jessica 当前是一套**分层清晰的模块化单体 + Ports & Adapters + 事件溯源 + 装饰器治理链 + 确定性证据系统**。设计目标明确：确定性、可审计、fail-closed，而不是追求吞吐或通用框架能力。

与 `v0.20.1` 相比，`v0.21.1` 的架构质量明显提升：

- 控制面与观察面已经分离，证据完整性由生产者侧 `TurnJournal` 负责；
- 持久化具备批处理与双预算背压；
- 事件契约分层且支持版本演进；
- CLI 领域能力已库化；
- 依赖边界、日志、指标、依赖审计和 OS 命令隔离已进入工程门禁；
- `v0.21.1` 又完成了 `jessica-engine/src/api.rs` 与 `jessica-acp/src/server.rs` 的纯机械拆分。

当前主要短板已从“实现层耦合”转为**运行形态与并发范围**：单进程、单工作区、工具串行、单库单写者，以及部分证据/能力边界尚未闭环。整体架构适合“可信度优先”的单机治理场景，距离生产级多会话 daemon 还需要一轮运行形态升级。

## 一、相较上次评估已解决或显著改善的问题

| 上次评估的问题 | 当前状态 | 依据 |
| --- | --- | --- |
| 控制面与观察面混在一条有损广播上 | 已解决：同步 `PreToolGate` + 生产者侧 journal；pump lag 只影响 `TurnOutcome::lagged` | ADR-0001、`Arch.md` §7.5 |
| 每事件一事务、持久化写放大 | 已改善：批量 SQLite 事务、group commit、事件数/字节双预算、控制槽位保留 | ADR-0002、`jessica-engine/src/journal.rs` |
| ACP 输出无界、sensor 阻塞 pump | 已解决：ACP 有界 FIFO 队列 + 控制保留容量；sensor 独立有界 worker | ADR-0001、ADR-0002 |
| `AgentEvent` 单一枚举承担所有语义 | 已改善：`RuntimeEvent` 封闭 + 版本化领域事件；`AgentEvent` 仅兼容解码 | ADR-0003、`jessica-core/src/event.rs` |
| 技能任务状态“双真相” | 已改善：技能任务生命周期进入事件流并支持投影重建 | ADR-0003、`jessica-memory/src/skill_jobs.rs` |
| `jessica-cli` 是应用单体 | 已解决：抽取 config/observability/mcp/evidence/app/acp，CLI 变成组合根 | ADR-0004、`Cargo.toml` |
| 缺依赖边界检查、日志、指标、依赖审计 | 已解决：`xtask`、`architecture.toml`、`jessica-observability`、`cargo-deny`、CI 门禁 | ADR-0005 |
| bash/exec 无 OS 级隔离 | 已改善：显式 `isolated` 模式提供进程组、rlimits、`no_new_privs`、Landlock 与默认禁网 | ADR-0005、`jessica-harness/src/isolation.rs` |
| `api.rs` / `server.rs` 过大 | 已改善：v0.21.1 纯机械拆分为子模块并保持公共路径 | `jessica-engine/src/api/`、`jessica-acp/src/server/` |

## 二、当前主要优势

### 1. 依赖边界由自动门禁强制，而非仅靠文档约定

- 16 个 workspace crate 的职责边界已清晰：`jessica-core` 为冻结契约，`jessica-engine` 是受治理 turn 装配点，`jessica-app`/`jessica-acp`/`jessica-cli` 分别承担应用装配、协议服务与薄适配。
- `architecture.toml` 是内部依赖白名单、外部重依赖归属与库层 print 卫生的唯一策略源。
- `xtask check-boundaries` 通过 `cargo metadata --locked` 校验真实依赖图，CI 独立执行；`cargo-deny` 同时检查 advisory、license、ban 与 source。
- 这让“依赖方向正确”成为可回归的工程事实，而不是只存在于架构图里。

### 2. 控制面与观察面分离，证据不变量明确

- guard 在工具产生副作用前同步完成；`EventPump` 不再执行控制决策。
- `TurnJournal` 位于生产者路径：有界队列施加背压，trace/legacy/哈希链在同一 SQLite 事务提交，`turn_ended` ack 是轮次成功的权威边界。
- 观察面 lag 只设置 `TurnOutcome::lagged`，不会把完整生产者 trace 错误标记为 `TraceIncomplete`。
- ACP 适配器在 `lagged` 时取消 prompt 且不提交截断历史，属于协议层更严格策略，不污染 engine 证据语义。

### 3. 持久化批处理与背压机制匹配证据优先目标

- `EventStore::append_traced_batch` 在单事务内提交 trace、legacy mirror 与哈希链；writer 做 barrier-aware group commit。
- queue 具备事件槽位 + 估算字节双预算，并为控制/终态事件保留容量。
- 批量内存中缓存 per-turn head/seq/hash，减少重复查询，同时保持逐条链语义。
- 结果管理器将大工具输出转为 artifact，避免大 payload 直接冲击上下文和 trace。

### 4. 事件契约可演进而非继续膨胀单一枚举

- `RuntimeEvent` 只保留驱动 AgentLoop 的封闭状态机事实；领域事件使用版本化 `EventEnvelope`/`EventRegistry`。
- trace schema v5 兼容 v1–v4；未知事件 kind/version 可保留而非视为损坏。
- 分级冻结（A/B/C）区分真正冻结面、版本化扩展面与内部实现面，避免早期冻结范围过宽。

### 5. 安全治理默认 fail-closed

- 工具暴露是“来源 ∩ allowlist ∩ profile ∩ 启用开关”；工具语义和 descriptor 由宿主拥有。
- `PolicyV2`、审批门、超时、结果管理与结果大小检查顺序固定；拒绝、超时、以及审批无法持久化都不会执行工具。
- WASM 具有 fuel/epoch/内存/table/instance 限制与显式只读目录能力；`isolated` 命令模式具备进程组、rlimits、`no_new_privs`、Landlock 文件系统边界和默认网络拒绝。
- 日志脱敏、ACP stdout 纯净、敏感环境变量 allowlist 等约束均已固化。

### 6. 工程治理与可观测性形成闭环

- `jessica-observability` 提供注入式 `MetricsRegistry`、确定性快照与日志订阅器；库 crate 只发 `tracing`，组合根负责初始化和 sink。
- 日志具备 stderr/file/ring sink、脱敏、轮转与 level/target 热重载；ACP 拒绝 ring sink 以保持 stdout/协议纯净。
- CI 运行 fmt、clippy `-D warnings`、全量测试、依赖边界与依赖审计；v0.21.1 验收为 **1488 passed, 0 failed, 2 ignored**。
- `xtask` 和 `architecture.toml` 使“架构约束”和“供应链约束”成为可执行门禁。

### 7. 证据与确定性能力是核心竞争力

- SHA-256 哈希链采用域分离与长度前缀字段编码；turn digest 与 bundle 聚合摘要均有 golden vector。
- 支持离线 bundle、turn-set manifest、审计、Ed25519 签名、确定性 replay 与数据生命周期删除（tombstone/receipt）。
- 确定性证据链使“模型是否完成”不再依赖自述，而依赖可验证事件和执行结果。

### 8. v0.21.1 改善了内部可维护性

- `api.rs` 拆为 request/outcome/engine/builder/tests；`server.rs` 拆为 transport/helpers/prompt/permission/output/tests。
- 公共路径保持兼容：`TurnRequest`/`TurnOutcome`/`Engine`/`EngineBuilder`、`jessica_acp::run` 与 `crate::server::AcpOutputQueue` 不变。
- 这种“保留 path 的机械拆分”为后续降低文件规模提供了可重复模板。

## 三、当前主要劣势与风险

### 1. 单进程、单工作区仍是最大结构性限制

- 一个 ACP 进程只服务启动时的一个 workspace root；memory/recorder/skills/WASM 都按启动 root 作用域。
- ACP `session cwd` 被限制在启动 root 内，无法在同一进程内服务多个项目。
- 若目标是“多项目共享 daemon”或通用嵌入 SDK，必须先完成 per-session workspace 与资源隔离。

### 2. 并发模型保守，扩展性受限

- 工具 `parallel_safe` 目前对所有工具为 `false`，同一轮的多个只读工具也串行执行。
- 每个 turn 虽有独立 `TurnJournal`/writer，但底层事件库仍通过共享 `EventStore` 锁串行访问；跨 turn 的批处理无法合并，多会话流式写入会争用同一存储锁。
- ACP 索引是单进程假设，没有跨进程写锁；`session/list` 不是并发写下的稳定快照；长会话每轮重写完整历史存在 O(n²) 存储放大。
- WASM 每次调用有 watchdog 线程与 per-tool `Mutex`，高并发下成本高；委派 token 预算并发时存在有界过冲。

### 3. 跨存储一致性与隐私删除仍未闭环

- 事件库、`memory.db`、`skills.db`、artifact 目录、ACP 索引之间没有跨存储事务。
- `trace forget` 只覆盖 trace + legacy 事件证据；memory/skills/artifacts/ACP 索引的全量隐私删除仍是 Deferred。
- artifact 正文未加密；拥有完整数据库写权限者可以重写并重算哈希链，必须依赖外部签名锚定。

### 4. 证据可信边界仍有缺口

- 已有 Ed25519 签名和 bundle 校验，但缺 RFC 3161 时间戳（G4 未批准）与 omission proof/负证据。
- 不记录 provider 原始 wire log；replay 不能完整重放 CLI 治理事件（其效果只体现在工具结果/终止原因中）。
- “可验证”较强，但“可证明生成时间、生成方与集合完整”仍不完整。

### 5. 能力与平台边界仍偏窄

根据 `Arch.md` §17.2 和当前实现：

- 无 `glob` 工具与 regex `grep`；无 Web Search（Deferred）。
- MCP 仅 stdio；`session/load`/`session/resume` 不接受 MCP server；HTTP/SSE 不支持。
- ACP 仅稳定 v1；v2、fork、archive、title、client fs 等不支持。
- 委派单层，子 Agent 不加载 WASM，不支持嵌套委派。
- Hook 是扩展点，但 engine/CLI 当前装配空 hooks。
- 记忆向量是确定性 byte n-gram embedding，而非语义模型。
- 预编译发布仅 Linux x86_64，校验和不是签名。
- 默认 `process` 命令模式不是强安全沙箱；cgroup 统计与通用 seccomp allowlist/deny-list 仍属后续事项。

### 6. 内部大文件与耦合并未完全消失

- `v0.21.1` 已拆 `api.rs`/`server.rs`，但 `jessica-engine/src/journal.rs`（约 4.9k 行）、`jessica-app/src/runtime.rs`（约 3.0k 行）、`jessica-memory/src/skill_jobs.rs`（约 2.6k 行）仍较大。
- `server.rs` 机械拆分新增约 103 处 `pub(super)`，说明 ACP 模块内部状态耦合仍然较深；拆分降低了文件长度，但没有消除概念耦合。
- 测试文件也偏大（`api/tests.rs` 约 2.9k 行、`server/tests.rs` 约 1.3k 行），后续可按主题继续拆分。

### 7. 文档治理尚未进入 main

- 当前 `main` 仍保留根目录 `Arch.md`、`DESIGN.md`、`PLAN.md`；`PLAN.md` 约 72 万字节，混合历史任务记录与 Deferred 条目。
- 文档治理分支已产出 `docs/` 结构与带过期标记的 Deferred，但尚未合入 `main`；因此当前版本的文档维护成本仍偏高。

### 8. 可观测与发布仍偏单机

- metrics 目前为进程内 registry + 可选 JSON 文件导出；无 OTLP/远程订阅或 HTTP metrics 服务。
- 缺少跨会话/跨 workspace 的全局使用预算与公平队列（当前主要是 per-turn 与部分 per-command 边界）。
- 历史上曾观察到个别时序敏感测试偶发失败；虽然本地压力重跑通过，仍建议持续关注测试稳定性。

## 四、建议的下一版本方向

建议将 **`v0.22.0` 主题定为「多会话/多工作区运行时 + 证据闭环」**，按业务里程碑选择优先级：

### 方向 A：并发模型与多工作区（Paseo 生产化优先）

1. **有界并行工具执行**：引入 `OrderedParallelExecutor`，按模型调用顺序做 preflight/审批，并发执行 `parallel_safe` 工具，结果按调用顺序回填，保持 trace/replay 顺序不变；`max_parallel_tools` 默认 1。
2. **事件库单 writer actor**：每个 `events.db` 一个 writer 持有写连接，跨 turn group commit + 读连接池；避免 `Arc<Mutex<EventStore>>` 与 `spawn_blocking` 直接争锁。
3. **per-session workspace**：session 级 cwd/workspace 作用域，memory/skills/artifact/recorder 按 session 或 workspace 隔离；ACP 索引跨进程 lease、稳定 `session/list` 快照、历史增量写入消除 O(n²)。
4. **子系统并发**：WASM 共享 epoch ticker + 并发实例槽位；命令全局/per-turn semaphore；委派 token 预算预扣与结算。

### 方向 B：证据可信边界补齐（审计/合规优先）

1. **RFC 3161 时间戳（G4）**：签名之上增加 TSA 锚定与失败语义。
2. **omission proof / turn-set manifest 纳入签名 bundle**：让“遗漏 turn”可被证明或至少可锚定预期集合。
3. **provider wire log 与完整治理 replay**：记录原始 provider 请求/响应；补齐 CLI 治理事件在 replay 中的语义。
4. **全存储隐私删除与 artifact 加密策略**：统一 memory/skills/artifacts/ACP 的删除与保留期语义。

### 方向 C：能力与协议扩展（功能覆盖优先）

- Anthropic 能力补齐、HTTP/SSE MCP、ACP v2 兼容评估、Web Search、glob/regex 等工具面扩展。

### 无论选哪个方向都建议做的两项收尾

1. **合并文档治理分支**：将 `Arch.md`/`DESIGN.md`/`PLAN.md` 收拢到 `docs/`，落实 Deferred 过期标记与归档规则，停止在历史 `PLAN.md` 中继续追加。
2. **继续按需拆大文件 + 补契约门禁**：优先 `journal.rs` 的边缘模块与 `runtime.rs`/`skill_jobs.rs`；在 `xtask` 增加内聚度与事件 registry/replay/verifier 契约测试门禁。

## 五、结论

`v0.21.1` 的架构优势集中在**自动强制的依赖边界、控制/观察分离、 durability/backpressure 设计、版本化事件模型、fail-closed 安全治理和确定性证据链**。前次评估的主要结构性风险已经基本收敛；当前问题主要是运行形态（单进程/单工作区）、并发模型（工具/存储串行）和证据闭环的最后几环。

因此，下一步不应继续无差别拆文件，而应把资源投入到：

1. **多会话/多工作区与有界并发**；
2. **跨 turn 持久化 writer actor 与读路径分离**；
3. **TSA/omission proof/provider wire log 等证据可信边界**；
4. **文档治理收拢与契约测试门禁**。

一句话总结：Jessica 当前是一套“可信度优先、工程纪律强”的 Agent Runtime，已具备扎实的正确性与证据基础；要进入生产级多会话服务，需要在并发与运行形态上做一次有边界的升级。
