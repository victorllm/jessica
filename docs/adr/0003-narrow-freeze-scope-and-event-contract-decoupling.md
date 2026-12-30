# ADR-0003: 收窄冻结范围、拆分事件契约并明确技能任务一致性边界

- **状态**：Accepted（已实施，2026-12-29）
- **日期**：2026-12-29
- **决策者**：Jessica maintainers
- **相关文档**：`docs/Arch.md`、`CLAUDE.md`、`docs/archive/arch-eval-2026-12-29.md`、`docs/adr/0001-separate-control-and-observation-planes.md`、`docs/adr/0002-persistence-batching-and-backpressure.md`
- **实施顺序**：事件信封与版本规则 → Trace v5 与未知事件保留 → 领域事件拆分 → 技能任务事件流 → 冻结范围收紧与兼容清理

## 背景

Jessica 的 `AgentEvent` 当前承担了所有事件语义：

- 运行时内核：`SessionStarted`、`RoundStarted`、`ModelDelta`、`RoundFinished`、`ToolCallStarted`、`ToolCallFinished`、`Error`、`SessionEnded`；
- 治理：`PolicyDenied`、`PermissionDecided`、`BudgetExceeded`、`AcceptanceFailed`；
- 委派：`ChildSessionStarted`、`ChildSessionEnded`；
- 上下文管理：`ContextCompressed`；
- 以及未来可能加入的技能任务等后台生命周期事件。

这导致以下问题：

1. **变更放大**：`AgentEvent` 被约 29 个源码文件、800 多处直接匹配。每新增一种事件，都要同步修改 `jessica-core`、`TurnJournal`、`EventPump`、replay、trace verifier、ACP mapper 和 CLI。
2. **版本耦合**：`AgentEvent::required_trace_schema_version` 把事件种类与全局 `TRACE_SCHEMA_VERSION` 绑定。新增事件词汇往往要升级全局 trace 版本，而不是只升级事件自身版本。
3. **中心化语义分支**：`TurnJournal::prepare_event` 通过匹配 `AgentEvent` 变体决定 attempt/session 归属、legacy mirror、child bracket、acceptance 归因和 trace-only 行为。新增事件很难避免修改该中心分支。
4. **冻结范围过宽**：`jessica-core` 和 `jessica-engine` 的公共 API 完全冻结，却把快速演进的领域载荷和投影类型也纳入冻结，导致实现层不断产生旁路状态和兼容性妥协。
5. **技能任务的“双真相”**：当前 `skill_jobs` 使用 Plan B：技能任务状态存储在 `skills.db` 的可变表中，不进入事件流，无法从事件重建；resume 的 enqueue 幂等性依赖 `skills.db` 唯一索引；任务在 `turn_ended` 之后异步入队，worker 还可能分开执行“写技能”和“更新 job 状态”两个事务。

P1 的目标不是继续向 `AgentEvent` 增加 `SkillJob*` 变体，而是把事件系统从“单一巨型枚举”调整为“稳定内核事件 + 开放领域事件”，并为技能任务定义独立事件流和明确一致性边界。

## 决策

### 1. 拆分运行时事件与领域事件

#### 1.1 `RuntimeEvent`：冻结的内核状态机事件

只保留驱动 AgentLoop、恢复和确定性重建所必需的运行时事件：

```rust
pub enum RuntimeEvent {
    SessionStarted { session_id: SessionId, messages: Vec<Message> },
    RoundStarted { round: u32 },
    ModelDelta { text: String },
    RoundFinished { round: u32, usage: Option<TokenUsage> },
    ToolCallStarted { call: ToolCall },
    ToolCallFinished { result: ToolResult },
    Error { message: String },
    SessionEnded { session_id: SessionId, reason: SessionEndReason },
}
```

`RuntimeEvent` 是封闭枚举，允许穷尽匹配；它不再承载 policy、approval、acceptance、child、context、skill 等领域语义。

#### 1.2 领域事件：开放 `kind` + 独立 `version`

治理、上下文、委派、技能等领域使用统一的开放事件信封：

```rust
pub struct EventEnvelope {
    /// 稳定事件类型，例如 "governance.policy.denied"、"skill.job.enqueued"
    pub kind: EventKind,
    /// 该事件类型自己的 schema 版本
    pub version: u16,
    /// 流、turn/attempt/session/child 归属
    pub attribution: EventAttribution,
    /// 领域载荷；线上表示为 JSON，领域层使用具体类型编解码
    pub payload: EventPayload,
}

pub enum EventAttribution {
    Turn { turn_id: TurnId },
    Attempt {
        turn_id: TurnId,
        attempt: u32,
        session_id: SessionId,
    },
    Child {
        turn_id: TurnId,
        attempt: u32,
        parent_call_id: String,
        session_id: SessionId,
    },
    Work { stream: WorkKey },
}
```

事件 kind 使用稳定的分层前缀：

```text
runtime.session.started
runtime.model.delta
runtime.tool.finished

governance.policy.denied
governance.permission.decided
governance.budget.exceeded
workflow.acceptance.failed

context.compressed
delegation.child.started
delegation.child.ended

skill.job.enqueued
skill.job.claimed
skill.job.attempt_failed
skill.job.completed
skill.job.failed
skill.job.skill_written
```

每个领域 crate 定义自己的强类型载荷和 `EventSchema`：

```rust
pub trait EventSchema {
    const KIND: &'static str;
    const VERSION: u16;
    type Payload: Serialize + DeserializeOwned + Send + Sync + 'static;

    /// 是否必须写入 legacy 事件日志
    fn legacy_mirror_policy(&self) -> LegacyMirrorPolicy;

    /// 该事件对 replay 的角色
    fn replay_role(&self) -> ReplayRole;

    /// 语义验证入口
    fn validate(&self, payload: &Self::Payload) -> Result<(), EventValidationError>;

    /// 可选：声明投影到 UI/ACP 的方式
    fn project(&self, payload: &Self::Payload, sink: &mut dyn ProjectionSink);
}
```

新增领域事件时：

- 不修改 `jessica-core::RuntimeEvent`；
- 不修改 `TurnJournal::prepare_event` 的中心 `match`；
- 只需在对应领域 crate 注册 `EventSchema`；
- ACP、终端、verifier、replay 只更新各自关心的投影/验证器。

### 2. 拆分 trace 信封版本与事件版本

`TRACE_SCHEMA_VERSION` 只表示 trace 信封结构版本，不再承载所有事件词汇的版本：

- `TRACE_ENVELOPE_VERSION`：只在信封字段、序列化结构或存储语义变化时升级；
- 每个事件 kind 拥有独立的 `version: u16`；
- 新增事件类型或可选字段不升级信封版本；
- 修改必填字段、删除字段或改变字段语义时升级该事件的 `version`。

目标 trace payload 结构：

```rust
pub enum TracePayload {
    /// 统一领域事件，kind/version 决定解码器与验证器
    Event {
        kind: EventKind,
        version: u16,
        payload: serde_json::Value,
    },
    /// trace 标记
    TurnStarted { mode: TraceTurnMode, messages: Vec<Message> },
    TurnEnded { reason: SessionEndReason },
    Gap { skipped: u64, reason: TraceGapReason },
}
```

旧 v1–v4 trace 中的 `Agent { event }` / `ChildAgent { event }` 由 `LegacyAgentEventCodec` 解码并规范化为领域事件；旧证据不需要重写，读取路径保持兼容。

### 3. 未知事件必须可保留

trace 读取器不得因为遇到未知 `kind` 或更高 `version` 就拒绝整条 trace：

- 存储层保留原始 `payload_json`，继续计算和验证哈希链；
- `trace verify` 将未知事件标记为 `unsupported` 或 `unknown_event`，而不是 `corrupt`；
- `trace digest` / `trace export` 仍包含并哈希原始字节；
- `replay` 只重放 `ReplayRole::Replayable` 的事件；未知或 observe-only 事件跳过并报告 `unsupported`；
- ACP/终端投影只处理自己认识的 kind，其余忽略或记录 debug 信息。

### 4. 归属、legacy mirror 与 replay 元数据外置

将当前 `TurnJournal::prepare_event` 中基于 `AgentEvent` 变体的中心语义分支迁移为“事件描述符/注册表元数据 + 显式归属”：

```rust
pub enum LegacyMirrorPolicy {
    Required,
    Optional,
    Forbidden, // 例如 permission、context compression、skill job
}

pub enum ReplayRole {
    RuntimeInput,
    RuntimeOutput,
    ReplayInput,   // 例如压缩证据
    ObserveOnly,   // 例如 policy/permission 审计
    NonReplayable, // 例如技能任务后台生命周期
}
```

规则：

- 运行时内核事件由 AgentLoop 携带 `session_id`，由 engine 补上 `attempt`；
- 治理、上下文、委派、技能事件在产生处显式提供 `EventAttribution`；
- child bracket 由 `ChildEventSink` / `ChildScope` 显式打开和关闭，journal 只验证 attribution 与 bracket 一致，不再根据 payload 变体猜测；
- legacy mirror 由 descriptor 决定，不再在 journal 中根据事件变体写分支。

### 5. 收窄冻结范围

将冻结策略改为分级：

#### A 级：真正冻结

- `RuntimeEvent` 既有变体与 serde 标签；
- `EventEnvelope` / `EventAttribution` / `TracePayload` 的信封结构；
- `TraceEvent` 的 turn、attempt、session 归属字段；
- `jessica-core` 能力 Trait（`LlmProvider`、`Tool`、`Guard`、`Policy`、`MemoryStore` 等）；
- `Engine::{run_turn_request, resume_turn}` 等高层入口签名和治理不变量。

#### B 级：版本化可扩展

- 领域事件 kind 与 payload；
- `EventSchema` 注册表；
- 事件描述符中的 mirror/replay/projection 元数据；
- `EngineConfig` 等通过 builder 和 `#[non_exhaustive]` 扩展的配置类型。

#### C 级：内部实现

- `TurnJournal`、`EventPump`、`EventStore` 内部结构；
- trace verifier、replay、ACP projector 的内部 dispatch；
- 具体投影 DTO。

冻结规则：

- 新增 `kind` 或新增可选字段属于兼容变更；
- 修改已有事件必填字段或语义必须提升该事件 `version`；
- 修改 `RuntimeEvent`、信封结构或 `Engine` 入口才需要单独评审；
- `AgentEvent` 仅作为兼容解码层保留，不再新增领域变体。

### 6. 技能任务状态：独立事件流与一致性边界

#### 6.1 不将技能任务事件加入 `AgentEvent`

拒绝按当前 Plan A TODO 直接添加 `AgentEvent::SkillJobEnqueued` 等变体，原因如下：

- 技能任务在 `turn_ended` 之后异步运行；
- 依赖外部模型调用，不可确定性 replay；
- 可能跨会话、跨进程恢复和重试；
- 与 AgentLoop 的运行时状态机无因果关系；
- 放入 `AgentEvent` 会继续扩大核心枚举，违反 P1 目标。

#### 6.2 独立 `skill_job_events` 事件流

在 `skills.db` 内建立 append-only 的 `skill_job_events`，将 `skill_jobs` 降级为物化投影：

```text
skill_job_sources(digest PRIMARY KEY, source_json, ...)   -- 内容寻址，避免重复存大文本
skill_job_events(seq PRIMARY KEY, job_key, kind, version, payload_json, occurred_at)
skill_jobs(job_key PRIMARY KEY, status, attempts, last_error, updated_at, ...)  -- 投影
skills(...)                                              -- 已蒸馏技能库
```

建议事件：

```text
skill.job.enqueued
  { job_key, source_digest, trigger, source_turn_id?, session_id, turn_index, created_at }

skill.job.claimed
  { job_key, attempt, worker_id, claimed_at }

skill.job.attempt_failed
  { job_key, attempt, retryable, redacted_error, failed_at }

skill.job.completed
  { job_key, attempt, skill_digest, completed_at }

skill.job.failed
  { job_key, attempt, redacted_error, failed_at }

skill.job.reclaimed
  { job_key, previous_attempt, stale_after_ms, reclaimed_at }
```

约束：

1. **确定性 `job_key`**：由 `(workspace_scope, session_id, turn_index)` 或等价字段哈希生成，作为 job stream 主键和幂等键。
2. **单事务状态转换**：每个 enqueue/claim/complete/fail/reclaim 都在一个 SQLite 事务中同时追加 `skill_job_events` 并更新 `skill_jobs` 投影。
3. **完成操作原子性**：蒸馏出的 skill 写入与 `skill.job.completed` 事件、job 投影更新应尽量在同一 `skills.db` 事务中完成；如果 `SkillSink` 与 `SkillJobQueue` 仍是两个接口，则由组合事务方法承担，避免“skill 已写入但 job 仍 processing”或反过来的状态。
4. **可重建**：`rebuild_from_events()` 按 `skill_job_events` 重建 `skill_jobs`；启动或审计时可校验投影与事件流一致性。
5. **敏感内容边界**：事件只存 `source_digest`、脱敏后的 `last_error` 和必要计数；原文放在内容寻址 source 表中，避免每个事件重复保存 prompt/答案。
6. **worker 重试**：每次尝试产生 `attempt_failed` 和/或 `claimed`；最终成功/失败才能产生终态事件。stale-claim 恢复产生 `reclaimed`，不会伪造正常完成。

#### 6.3 跨 turn / 技能流的一致性边界

| 领域 | 事实来源 | 用途 |
| --- | --- | --- |
| Turn trace | `events.db` 的 trace/legacy 事件 | Agent 执行证据、恢复、replay、审计 |
| Skill job stream | `skills.db` 的 `skill_job_events` | 技能蒸馏任务生命周期、重试、重建 |
| Skill library | `skills.db` 的 `skills` | 已激活/草稿技能内容 |

关联键：

- `job_key`；
- `source_turn_id`（建议 `SkillPort` 从 engine 接收 `TurnId`，当前只传 `session_id`/`turn_index`）；
- `session_id`、`turn_index`；
- `source_digest`。

明确边界：

- Turn trace 不依赖技能任务是否成功；技能后处理仍 fail-open，不改变轮次结果；
- Replay 不打开 `skills.db`，不读取 skill job 状态；技能任务事件标记为 `ReplayRole::NonReplayable`；
- 如果要求“轮次成功必然留下技能任务入队意图”，在 `events.db` 增加 **post-turn outbox**：
  - 在 `finish_turn` / `turn_ended` 同事务写入 `SkillJobRequested` outbox 意图；
  - 后台 dispatcher 读取 outbox，将 `skill.job.enqueued` 幂等写入 `skills.db`；
  - 崩溃后重试，`job_key` 保证不重复入队；
  - 若不需要强保证，则明确记录：技能入队是 fail-open/至少一次语义，不能依赖 turn trace 重建技能任务状态。

推荐使用 outbox 方案，因为它既保持 turn trace 与 `skills.db` 的所有权分离，又消除了“轮次已提交、技能任务入队失败后永久丢失”的窗口。

## 不变量

1. `RuntimeEvent` 保持封闭且只包含运行时状态机事件；新增领域语义不修改它。
2. 每个领域事件有稳定 `kind` 和独立 `version`；信封版本与事件版本分离。
3. 未知事件 kind/version 可保留、可导出、可验证链完整性；语义 verifier 报告 unsupported，而不是 corrupt。
4. 归属和 legacy mirror 由显式 attribution + descriptor 决定，不依赖中心 payload 枚举。
5. Turn trace 是 Agent 执行的权威证据；Skill job stream 是任务生命周期的权威证据；两者没有跨库伪事务。
6. 技能任务投影可由 `skill_job_events` 重建；任务状态转换与事件追加原子提交。
7. Replay 只消费可重放事件，不因 skill job 状态或领域审计事件改变输出。
8. 旧 v1–v4 trace 保持可读、可验证、可导出。

## 后果

### 正面后果

- 新增领域事件不再需要修改 `jessica-core` 的巨型事件枚举和全局 trace 版本。
- `AgentEvent` 的跨 crate 匹配面显著缩小；运行时内核保持精简和可穷尽验证。
- 未知事件前向兼容，旧读取器不会因新事件拒绝整条证据链。
- 技能任务状态可重建、可审计，双真相问题有明确解决路径。
- 冻结面聚焦到真正稳定的内核契约和装配入口，降低实现层演进阻力。

### 负面后果与风险

- 需要引入事件注册表、领域编解码器和投影分发，短期实现复杂度上升。
- 开放载荷削弱编译期穷尽匹配，需要通过强类型领域 API、schema 注册和契约测试补回安全性。
- trace schema v5 和旧 v1–v4 兼容解码需要额外迁移与 fixture 测试。
- 技能任务独立流与 outbox 带来至少一次投递和幂等处理要求，需要严格测试去重、重建和部分失败。
- 如果 outbox 与 turn close 不在同一事务，仍会留下丢失窗口；推荐将意图写入与 `turn_ended` 同事务。
- `AgentEvent` 兼容别名需要明确废弃周期，避免长期存在两套事件词汇。

## 考虑过的替代方案

### 继续向 `AgentEvent` 添加 `SkillJob*` 变体

拒绝。继续扩大冻结枚举和跨 crate 修订面，并把异步、非确定性任务混入运行时事件。

### 让技能任务完全进入 turn trace

拒绝。worker 在 `turn_ended` 后运行且调用外部模型，会破坏轮次证据的不可变性和确定性。

### 保留当前 Plan B，只写文档

只能作为最小临时方案，不能解决重建和双真相问题；若采用，必须明确它不支持从 trace 重建任务状态。

### 用一个 `AgentEvent::Custom(Value)` 兜底

拒绝。虽然表面上减少枚举变体，但失去类型、校验和语义分发，verifier/replay 只能将其视为不透明数据。

### 每次新增事件都升级全局 `TRACE_SCHEMA_VERSION`

拒绝。会把领域演进和信封结构演进绑在一起，导致读取器兼容成本持续上升。

## 实施切片

1. **Slice 1：事件信封与版本规则**  
   在 `jessica-core` 增加 `EventKind`、`EventAttribution`、`EventEnvelope`、`EventSchema`、`ReplayRole`、`LegacyMirrorPolicy`；保留 `AgentEvent` 作为旧 v1–v4 兼容解码类型，停止新增领域变体；建立旧事件到新 kind 的兼容映射表。
2. **Slice 2：Trace v5 与未知事件保留**  
   新写入使用统一 `TracePayload::Event`（kind + version + payload）；分离信封版本与事件版本；读取器保留未知 kind/version 原始 JSON；verifier 返回 unsupported 而非 corrupt；补充 v1–v4 兼容与 digest/chain 测试。
3. **Slice 3：拆分治理/上下文/委派事件**  
   将 `PolicyDenied`、`PermissionDecided`、`BudgetExceeded`、`AcceptanceFailed`、`ContextCompressed`、`ChildSession*` 迁移到领域事件模型；`EventPump`、ACP mapper、replay、verifier 改为按 kind/registry 分发；`TurnJournal::prepare_event` 的中心分支迁移为 descriptor/attribution/bracket 校验。
4. **Slice 4：技能任务事件流**  
   增加 `skill_job_events`、`skill_job_sources`，将 `skill_jobs` 改为投影；每个状态转换单事务写入事件 + 投影；增加 `rebuild_from_events` 和一致性校验；worker 的 claim/complete/fail/reclaim 全部事件化，skill 写入与完成尽量同事务；若采用 outbox，增加 turn close 时的 `SkillJobRequested` 意图和 dispatcher。
5. **Slice 5：收窄冻结范围与清理**  
   更新 `CLAUDE.md`、`docs/Arch.md` 和 ADR，明确 A/B/C 级冻结范围；提供 `EventRegistry` 注册 API 和契约测试；标记 `AgentEvent` 领域变体为 deprecated；删除中心枚举匹配，补充“新增领域事件无需修改 core/engine”的回归测试。

## 验证方式

每个切片完成后运行仓库完整验收：

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo tree -p jessica-engine --edges normal
```

重点新增测试：

- 在测试领域新增一个事件 kind，无需修改 `RuntimeEvent`、`TurnJournal` 主匹配或 ACP 中心枚举即可注册、持久化、验证和导出。
- v1–v4 旧 trace 继续可读、可验证、可导出；v5 新事件可验证。
- 未知 kind/version 保留原始 payload，哈希链验证成功，语义验证报告 `unsupported` 而非 `corrupt`。
- 归属和 legacy mirror 由显式 attribution/descriptor 决定，child bracket 行为保持一致。
- Replay 只消费可重放事件，未知、observe-only、skill job 事件不改变 replay 输出。
- 从 `skill_job_events` 重建的 `skill_jobs` 与在线投影一致；删除/重建投影不丢失任务历史。
- 崩溃/重试场景下 outbox 至少一次投递、`job_key` 幂等、无重复入队或丢任务。
- 并发 worker claim/reclaim、complete/fail 与投影更新保持原子一致。

## 实施结果（2026-12-29）

Slice 1–5 已按上述顺序落地，主要实现如下：

1. **Slice 1 — 事件信封与版本规则**
   - 新增 `jessica_core::event`：`EventKind`、`EventAttribution`、`EventEnvelope`、`EventPayload`、`EventData`、`EventSchema`、`EventRegistry`、`LegacyMirrorPolicy`、`ReplayRole`。
   - `RuntimeEvent` 保持封闭，仅含 `SessionStarted`、`RoundStarted`、`ModelDelta`、`RoundFinished`、`ToolCallStarted`、`ToolCallFinished`、`Error`、`SessionEnded`；`BudgetExceeded` 归入 `governance.budget.exceeded` 领域事件。
   - 内置治理、权限、预算、验收、上下文、委派载荷均实现 `EventData`；`EventRegistry::builtin()` 可注册全部内置 schema。
   - `AgentEvent` 保留为 v1–v4 兼容层；旧事件到新 `kind` 的映射集中在 `AgentEvent::event_kind` / `try_into_event_payload` / `legacy_routing`，领域变体标记 deprecated。
2. **Slice 2 — Trace v5 与未知事件保留**
   - `TRACE_SCHEMA_VERSION` 升至 5；新增 `TracePayload::Event { event_kind, version, payload }` 与可选信封字段 `parent_call_id`。因 `TracePayload` 的 serde 内部 tag 已占用 `kind`，线上字段名采用 `event_kind`。
   - 新写入使用 `TracePayload::Event`；v1–v4 的 `Agent` / `ChildAgent` 保持可读、可验证、可导出。
   - 存储校验未知事件时保留原始 JSON 并继续计算链哈希；未知 kind/version 不导致拒绝或 corrupt。
   - verifier 将无法解释的事件写入 `unsupported_events`，不影响 `ok/open` 状态；replay 跳过未知与 observe-only 事件；digest/export/bundle 保留原始字节。
3. **Slice 3 — 领域事件拆分与消费者适配**
   - `TurnJournal::prepare_event` 不再逐变体匹配 `AgentEvent`，改为匹配兼容描述符 `LegacyEventRouting`；状态机动作、归属与 legacy mirror 由描述符决定。
   - 新增 `TurnJournal::record_event_envelope` 通用路径，供新领域事件直接写入 v5 trace；它校验 turn/attempt/child bracket 归属，不需要修改 `RuntimeEvent` 或 journal 中心匹配。
   - trace verifier、replay、bundle export 使用统一 legacy 投影与 `LegacyMirrorPolicy` 判断 mirror/trace-only；child 事件使用信封 `parent_call_id`。
   - 运行时广播总线仍保留 `AgentEvent`（A 级冻结）以保持 engine/ACP/终端集成兼容；trace 消费者不依赖未来领域变体。
4. **Slice 4 — 技能任务事件流**
   - `skills.db` 新增 `skill_job_sources` 与 append-only `skill_job_events`；`skill_jobs` 改为投影，新增 `job_key`、`source_digest` 列与幂等回填迁移。
   - 事件包括 `skill.job.enqueued`、`claimed`、`attempt_failed`、`reclaimed`、`skill_written`、`completed`、`failed`，均带独立 `version` 和强类型 `EventData`。
   - enqueue/claim/reclaim/complete/fail 在同一 `BEGIN IMMEDIATE` 事务中追加事件并更新投影；重复 enqueue 不追加事件；错误与事件载荷均脱敏且不重复保存原始 source。
   - 新增 `rebuild_from_events()`、`projection_matches_events()`、`list_job_events()`；数据生命周期删除终态任务时同步清理其事件与孤儿 source。
   - CLI worker 通过 `SkillJobQueue::attempt_failed` 记录每次失败尝试，`StoreSkillSink` 记录 `skill.job.skill_written` 并保留幂等重试；`store.complete` 读取最新 skill digest。
   - **Outbox 决议**：本阶段不实现 `events.db` post-turn outbox。技能入队保持 fail-open/至少一次语义，依赖确定性 `job_key` 去重；turn trace 与 skills.db 的边界已在代码与文档中显式声明。若未来要求“轮次提交必然留下入队意图”，应新增 outbox 并在 `turn_ended` 同事务写入意图。
5. **Slice 5 — 冻结范围与兼容清理**
   - `CLAUDE.md` 与 `docs/Arch.md` 更新为 A/B/C 分级冻结策略；`AgentEvent` 领域变体标记 deprecated，仅作兼容解码。
   - 新增事件注册表契约测试：测试域事件经 `EventRegistry` 注册、经通用 `EventEnvelope` 路径持久化、经 trace verify/export 保留，无需修改 `RuntimeEvent` 或 journal 中心匹配。
   - 完整验收通过：`cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`、`cargo tree -p jessica-engine --edges normal`、`cargo run -p jessica-engine --example governed_turn`。

## 决议与后续事项

- **Outbox**：如“实施结果”所述，本阶段采用明确的 fail-open/至少一次边界 + 确定性 `job_key` 幂等，不引入 outbox；后续需要强投递保证时再单开 Task。
- **技能写入与完成原子性**：`SkillSink` 与 `SkillJobQueue` 仍是两个独立的 harness 接口，因此 `skill.job.skill_written` 与 `skill.job.completed` 是两个相邻事务；幂等 skill 写入、确定性 `job_key`、stale-claim 恢复与 `skill_written` 事件共同保证重试一致性。要求严格单事务完成时，需要再扩展组合接口。
- **`SkillPort` 携带 `TurnId`**：本阶段未修改冻结的 `SkillPort` 签名；技能事件以 `job_key` 关联 `session_id` 与 `turn_index`，后续可增加 `source_turn_id` 字段（属于可选字段，兼容变更）。
- **`AgentEvent` 废弃窗口**：领域变体现在为 deprecated；计划在 1.0 前移除领域变体，仅保留运行时事件与兼容解码函数。
- **`EventPayload` 内存表示**：采用 `Runtime(RuntimeEvent)` + `Domain(DomainEvent)` 分层 + typed `EventData` 注册表解码，不在公共信封中使用 `Box<dyn Any>`，避免对象安全与跨进程序列化复杂度。
- **命名与冲突规则**：`EventKind` 强制小写 ASCII、点分非空段、长度上限 128 字节；`runtime.` 前缀保留给 `RuntimeEvent`，`EventRegistry::register` 拒绝重复 `(kind, version)` 与保留前缀。
