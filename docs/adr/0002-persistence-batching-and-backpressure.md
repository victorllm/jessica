# ADR-0002: 持久化批处理与背压

- **状态**：Accepted
- **日期**：2026-12-29
- **决策者**：Jessica maintainers
- **相关文档**：`docs/Arch.md`、`CLAUDE.md`、`docs/archive/arch-eval-2026-12-29.md`、`docs/adr/0001-separate-control-and-observation-planes.md`
- **实现顺序**：存储批量事务 → 批量 journal 接口 → TurnJournal group commit → 双预算背压 → ACP 有界输出 → 确定性 delta 合并与指标
- **实现状态**：Slice 1–6 已完成（2026-12-29）

## 背景

Jessica 的证据优先语义要求生产者事件、legacy mirror 和 trace 条目可靠落盘。当前持久化路径为：

```text
AgentLoop
  └─ EventSink::emit
      └─ TurnJournal 有界 mpsc（1024 条）
          └─ writer_loop
              └─ EventJournal::record_traced
                  └─ EventStore::append_traced
                      └─ 每个事件独立 SQLite 事务 + synchronous=FULL fsync
```

由此产生以下问题：

1. **持久化写放大**：每个 `ModelDelta` 等事件都可能触发一次独立事务和 fsync，流式轮次的提交次数与事件数同阶。
2. **批处理落点不完整**：`EventJournal` 只有单条 `record_traced`；`TurnJournal` 的 `TraceBatch` 仍逐条调用 `record_traced`，存储层没有批量事务 API。
3. **背压只按条数**：队列容量只限制 1024 条事件，单条事件可能包含完整对话、压缩摘要或大工具结果，字节数没有上限。
4. **终止事件与流式数据竞争容量**：高背压下，流式事件可能占满队列，使 `SessionEnded` / `BudgetExceeded` 等控制事件延迟进入。
5. **ACP 输出无界**：`jessica-cli/src/acp.rs` 使用 `mpsc::unbounded_channel()`，慢客户端可能导致内存持续增长。
6. **上游事件体量未削峰**：极小的流式文本片段会逐条进入持久化路径。

持久化队列的背压本身是正确设计，但当前瓶颈在于“每事件一事务”和“只有条数预算”。不能通过放宽 `synchronous=FULL` 或丢弃生产者事件来简单换取吞吐。

## 决策

采用分层方案：**存储层批量事务、writer 层屏障感知的 group commit、持久化队列事件数 + 字节数双预算、观察/协议路径有界 fail-closed。**

### 1. 存储层：`EventStore::append_traced_batch`

在 `jessica-memory` 增加批量写入 API，将一批 trace 记录放在**一个 SQLite 事务**中提交：

```rust
pub struct TracedWrite<'a> {
    pub trace: &'a TraceEvent,
    pub legacy: Option<(&'a SessionId, &'a AgentEvent)>,
    pub timestamp: Timestamp,
}

impl EventStore {
    pub fn append_traced_batch(
        &mut self,
        writes: &[TracedWrite<'_>],
    ) -> Result<Vec<StoredTraceEvent>, EventStoreError>;
}
```

实现要求：

1. **事务前预检**：校验所有信封和 legacy mirror，并完成 payload 序列化；任何记录非法时直接失败，不产生部分事务。
2. **单事务提交**：一批 trace/legacy 条目在一个事务中写入并提交一次；任一记录失败则整批回滚。
3. **批内状态缓存**：
   - 每个 `turn_id` 只读取一次 `trace_heads`、最后序号、`closed`、schema version 和 `previous_hash`；
   - 在内存中按序推进 `seq` 与哈希链；
   - 批次结束时统一 upsert `trace_heads`。
4. **legacy 序号缓存**：按 `SessionId` 缓存本批次下一个 legacy `seq`，避免每条事件重复查询 `MAX(seq)`。
5. **链语义不变**：批内逐条计算 `entry_hash`，最终 `trace_events`、`trace_chain` 与逐条写入完全一致。
6. **兼容性**：现有 `append_traced` 委托到单元素批量实现，避免维护两套序号/链逻辑。

### 2. 引擎层：批量 `EventJournal` 与 `TurnJournal` group commit

#### 批量接口

在 `EventJournal` 上增加带默认实现的批量方法：

```rust
pub struct TracedRecord {
    pub trace: TraceEvent,
    pub legacy: Option<(SessionId, AgentEvent)>,
}

#[async_trait]
pub trait EventJournal: Send + Sync {
    async fn record_session_start(
        &self,
        session_id: &SessionId,
        messages: &[Message],
    ) -> Result<(), RecorderError>;

    async fn record_traced(
        &self,
        trace: TraceEvent,
        legacy: Option<(SessionId, AgentEvent)>,
    ) -> Result<(), RecorderError>;

    async fn record_traced_batch(
        &self,
        records: Vec<TracedRecord>,
    ) -> Result<(), RecorderError> {
        for record in records {
            self.record_traced(record.trace, record.legacy).await?;
        }
        Ok(())
    }
}
```

- 默认实现保证既有 mock/外部实现源码兼容。
- `EventRecorder` 覆盖默认实现：一次 `spawn_blocking`、一次 `Arc<Mutex<EventStore>>` 加锁、一次 `append_traced_batch`。

#### Writer group commit

`TurnJournal` 的 `JournalCommand` 保持数据/屏障分类：

- **数据命令**：`Trace`、`TraceBatch`
- **屏障命令**：`SessionStart`、`Finish`、`Flush`、`Shutdown`

Writer 维护 `PendingBatch`：

1. 收到首个数据命令后开始积累。
2. 连续收集后续 `Trace` / `TraceBatch`，直到：
   - 事件数达到 `batch_max_events`；
   - 估算字节数达到 `batch_max_bytes`；
   - 队列为空并等待达到 `batch_linger`。
3. `TraceBatch` 是不可拆分单元；若加入后超限，先提交当前批次，再将整个 `TraceBatch` 作为下一批。
4. `SessionStart` 是硬屏障：先提交待处理批次，再提交 session bootstrap，保证 bootstrap 先于该 session 事件。
5. `Finish` 可以把 `TurnEnded` 作为同批最后一条记录，与之前排队事件一起原子提交；只有提交成功后才回复 ack。
6. `Flush` 提交所有待处理批次后回复 ack，不写 `turn_ended`；用于失败路径刷新已捕获的尾部事件。
7. `Shutdown` 尝试提交待处理批次后有界退出。

Ack 语义保持不变：

- `EventSink::emit` 成功表示事件已被 journal 接受并入队，不等待 SQLite 提交。
- `finish_turn` 的 ack 是轮次成功边界，表示所有事件和 `turn_ended` 已提交。
- 若批次提交失败：整批回滚、记录唯一 integrity failure、取消 agent、失败所有等待 ack、停止后续写入，最终返回 `TraceIncomplete`。

### 3. 持久化队列背压：事件数 + 字节数双预算

`TurnJournal` 同时限制：

```text
max_queued_events = 1024
max_queued_bytes  = 8 MiB
```

引入 `JournalBudget`：

- 事件入队前同时申请事件数和保守字节预算；
- 字节大小采用安全上界估算（内容字段长度 + 固定信封/JSON 开销），实际序列化大小由存储层在批次预检时确定；
- writer 提交成功或失败后释放预算，并唤醒等待生产者；
- 关闭或 integrity failure 时向等待者广播错误，避免永久等待。

背压与取消规则：

- 普通数据事件等待容量时必须响应 `CancellationToken`，避免取消后卡在容量申请上。
- 为控制/终止事件保留少量容量（例如 4 个事件槽位及固定字节预算），供 `SessionEnded`、`BudgetExceeded`、`Error` 等事件使用，避免高流式负载下无法排入终态事件。
- 保留容量不改变 FIFO：终态事件只能在所有此前已接受事件之后写入。
- 证据路径队列满时**阻塞生产者，不丢事件**；观察/传感器路径溢出只设置 `TurnOutcome::lagged`；协议路径溢出 fail-closed。

### 4. ACP 输出背压

将 `jessica-cli/src/acp.rs` 的无界更新通道改为有界 FIFO：

```text
max_acp_updates   = 1024
max_acp_bytes     = 4 MiB
control_reserve   = 8 slots
```

规则：

1. `UpdateSink::publish` 是同步接口，不得阻塞 pump；普通 `SessionUpdate` 使用 `try_send`。
2. 超过更新预算/队列满时，设置 `overflowed` 标志并取消当前 prompt；后续更新不再入队。
3. `Permission` 和 `Barrier` 是异步调用方，可等待 `Sender::reserve()`；队列为控制消息保留容量，保证审批和屏障不被流式更新挤掉。
4. 保持 FIFO 顺序：工具调用更新先入队，审批请求共享同一 writer 顺序，客户端先看到被询问的调用。
5. `run_prompt_worker` 在响应/提交历史前检查 `overflowed`；溢出时返回 prompt failure 且不提交被截断的历史。

### 5. 可选上游削峰：确定性 `ModelDelta` 合并

group commit 解决 fsync 次数，若 provider 返回大量极小 `TextDelta`，事件量仍会放大。可作为独立后续任务：

- 在 `AgentLoop::model_turn` 中缓存连续 `TextDelta`；
- 仅在确定性边界 flush：达到字节阈值（如 1 KiB）、达到 delta 计数阈值（如 8）、遇到 `ToolCallRequested` / `Done` / `Error` / 取消或任何非文本事件；
- **禁止 wall-clock 定时触发**，否则相同模型输出在不同调度下会产生不同事件边界，破坏 trace/replay 确定性；
- 必须同步更新 replay、verifier 和事件顺序测试。

该优化不应与 group commit 捆绑，以降低 trace/replay 语义风险。

## 默认参数

| 参数 | 建议默认值 | 说明 |
| --- | --- | --- |
| `journal_queue_events` | 1024 | 维持现有条数上限 |
| `journal_queue_bytes` | 8 MiB | 防止大事件绕过条数限制 |
| `batch_max_events` | 128 | 控制单事务规模 |
| `batch_max_bytes` | 512 KiB | 控制 SQLite 锁持有时长 |
| `batch_linger` | 2 ms | 仅 writer 侧合并，不进入 trace 语义 |
| `acp_queue_updates` | 1024 | 协议输出有界 |
| `acp_queue_bytes` | 4 MiB | 限制大文本/大结果消息 |
| `acp_control_reserve` | 8 | 保留审批/屏障容量 |
| `sensor_queue_events` | 1024 | 现有 observation 有界队列 |

参数先作为 engine 内部常量/私有配置落地；若开放到 `EngineConfig` 或 CLI TOML，需单独申请冻结 API 变更。

## 必须保持的不变量

1. 每个 batch 在一个 SQLite 事务中提交；批内任一写入失败，整批回滚。
2. legacy 事件与 trace 条目始终同事务写；不出现单边镜像。
3. trace 序号连续，哈希链逐条按序计算，批次不改变最终链结果。
4. `turn_ended` 在所有已接受事件之后，并与最后一批原子提交。
5. `Finish`/`Flush` ack 只在依赖它的全部批次提交成功后返回。
6. 证据路径队列满时阻塞生产者，不静默丢事件；取消可解除等待，但已接受事件不得静默丢失。
7. 观察/协议路径内存有界；溢出必须显式反映在 `lagged` 或 prompt failure 中。
8. 同一事件序列在不同批大小配置下，最终事件序号、payload 与哈希链语义必须一致。
9. 不使用 `synchronous=NORMAL` 或异步 WAL 替代 `synchronous=FULL`。

## 后果

### 正面后果

- 流式轮次的 fsync 次数从 `O(events)` 降到 `O(batches)`，显著降低持久化延迟和 I/O 放大。
- 批量事务同时消除逐条查询 head、MAX(seq) 和重复加锁/任务切换开销。
- 字节预算防止大事件导致内存失控，保留容量保证终态事件可入队。
- ACP 慢客户端不再造成无界内存增长，且不会静默提交截断历史。
- `TraceBatch`、`TurnEnded`、`Flush` 的屏障语义使批处理与现有证据链可证明等价。

### 负面后果与风险

1. **单事务更大**：批次过大会延长 SQLite 写锁持有时间；通过 `batch_max_events` / `batch_max_bytes` 限制。
2. **批内失败回滚面更大**：一条坏记录会使同批事件全部回滚；因为轮次本来就按 `TraceIncomplete` 失败，这符合 fail-closed 语义，但错误定位需要保留批次上下文。
3. **公共 API 增补**：`EventJournal::record_traced_batch` 是 `jessica-engine` 公共 API 增加，实施前需冻结 API 例外；默认实现保持源码兼容。
4. **背压等待可能影响交互延迟**：高负载下生产者等待磁盘；需提供清晰日志/指标，避免无界等待。
5. **终止保留容量的边界**：需测试取消、writer 失败和容量耗尽组合，确保不死锁、不丢已接受事件。
6. **可选 delta 合并影响 trace 边界**：必须先定义并验证 replay/verifier 契约，不能顺带实施。

## 考虑过的替代方案

### 只增大队列容量

拒绝。掩盖写入瓶颈，增加内存占用和尾延迟，无法减少 fsync。

### 使用 `synchronous=NORMAL` 或仅依靠 WAL

拒绝。会降低崩溃耐久性，违背证据优先与 fail-closed 目标。

### 整个轮次一个事务

拒绝。事务过大、锁持有时间长、失败回滚代价高，且不能分批释放背压。

### 只做 `EventJournal::record_traced_batch`，不改 writer

拒绝。若 writer 仍逐事件调用 batch(1)，无法合并 fsync。

### 按 wall-clock 定时合并 `ModelDelta`

拒绝。事件边界依赖调度和时钟，破坏确定性 trace 与 replay 一致性。

### 使用无界 channel 或后台 detached task 承载写入

拒绝。内存不可控，且关闭/失败语义不清晰。当前 `TurnJournal` 已有界队列与 confirmed `Finish` 边界应保持。

### 引入外部队列/服务

当前单进程 CLI 场景不采用；增加部署复杂度且不解决单进程 SQLite 事务粒度的核心问题。

## 实施切片

1. **Slice 1：`EventStore::append_traced_batch`**  
   单事务批量写入、事务前预检、批内 head/seq/chain 缓存；`append_traced` 委托单元素批量。
2. **Slice 2：`EventJournal` 批量接口与 `EventRecorder` 覆盖**  
   增加带默认实现的 `record_traced_batch`；生产实现一次 `spawn_blocking` + 一次存储锁。
3. **Slice 3：`TurnJournal` group commit**  
   实现 `Trace`/`TraceBatch` 聚合、`SessionStart`/`Finish`/`Flush`/`Shutdown` 屏障、`TurnEnded` 同批提交和 ack 语义。
4. **Slice 4：双预算背压与终止保留容量**  
   加入事件数 + 字节预算、取消感知等待、控制事件保留容量和失败唤醒。
5. **Slice 5：ACP 有界输出队列**  
   替换 `unbounded_channel`，加入更新预算、控制保留容量和溢出 fail-closed。
6. **Slice 6（可选）：确定性 `ModelDelta` 合并与指标**  
   在 trace/replay 边界契约明确后实施；补充 commit 数、批大小、队列字节数、背压等待和溢出指标。

## 验证方式

每个切片完成后运行仓库完整验收：

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo tree -p jessica-engine --edges normal
```

重点新增行为测试：

- 批量写入 1/2/128 条事件后，序号、哈希链、legacy mirror 与逐条写入一致。
- 批内第 N 条失败时整批回滚，无 `turn_ended`，此前批次保留。
- `TraceBatch` 不被拆分或重排；`Finish` ack 前 `turn_ended` 已提交；`Flush` ack 前先前事件已提交。
- 1000 个配置内事件在默认批量参数下提交次数受 `batch_max_events` 约束。
- 队列按字节和条数同时背压；生产者阻塞而不丢事件；取消可唤醒；终止事件可通过保留容量进入。
- writer 失败时所有等待中的生产者/ack 被唤醒，无死锁。
- ACP 慢客户端下队列有界；溢出导致 prompt 失败且不提交历史；审批请求仍保持顺序并送达。
- 同一事件序列在 `batch_max_events = 1` 与默认批量配置下产生相同 digest、事件序列和 replay 结果。
- SIGKILL 后已提交批次可完整恢复，不出现部分批次。

## 实施结果（2026-12-29）

Slice 1–6 已实现：

- **Slice 1**：`jessica-memory::EventStore::append_traced_batch` 支持单事务批量写入；事务前预检/序列化、批内 turn head/哈希链缓存、多 session legacy 序号缓存；`append_traced` 委托单元素批量实现。新增与单条写入等价、整批回滚和多 session 序号行为测试。
- **Slice 2**：`EventJournal::record_traced_batch` 增加默认回退实现；`EventRecorder` 覆盖为一次 `spawn_blocking` + 一次存储锁 + 一次批量事务。
- **Slice 3**：`TurnJournal` writer 聚合连续 `Trace` / `TraceBatch`，默认上限 128 条、512 KiB 估算字节、2ms linger；`SessionStart`、带 ack Trace、`Flush`、`Finish`、`Shutdown` 保持屏障语义；`Finish` 把 `TurnEnded` 放入最后一批并仅在提交后 ack。
- **Slice 4**：`JournalBudget` 同时限制 1024 个数据槽位 + 4 个控制保留槽位和 8 MiB 估算字节（256 KiB 控制保留）；数据和控制事件走不同额度，关闭/失败会唤醒等待者；取消不会导致已接受事件被丢弃。
- **Slice 5**：ACP 每 prompt 输出队列改为有界队列（1024 更新 + 8 控制保留，4 MiB 估算字节）；同步 UpdateSink 走 `try_send`，溢出取消 prompt 且 barrier/提交 fail-closed；审批和 barrier 可等待保留控制容量。
- **Slice 6**：`AgentLoop` 支持确定性 `ModelDelta` 合并（engine 生产轮次默认 1024 字节/8 个 fragment 阈值；`replay`、子 Agent 路径保持原始边界以避免改变已记录事件）；新增 `JournalStats` 内部快照记录 commit 数、trace 事件数、估算字节、最大批大小、背压等待和当前队列字节数，并在 journal 关闭时输出 debug 指标。

行为测试新增覆盖：批量与单条写入等价、整批回滚、多 session legacy 序号、group commit 上限与 `TurnEnded` 同批提交、字节预算背压与控制头寸、ACP 队列溢出与控制保留、runtime fragment/byte 阈值与取消 flush、engine coalescing 持久化结果、coalesced delta replay 边界保持。

验证命令：

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo tree -p jessica-engine --edges normal
```

全部通过。

## 待确认事项

- 批量参数是否需要通过 `EngineConfig` / CLI TOML 暴露，以及其冻结 API 影响。
- 批次时间戳采用“每条事件捕获”还是“批次统一时间”；当前建议保持逐条非递减时间戳语义。
- 是否为 `EventStore::append_traced_batch` 增加精确的批内进度/错误定位信息，以便失败日志指出失败记录在批次中的位置。
- 是否将确定性 `ModelDelta` 合并纳入下一阶段，并同步调整 replay/verifier 的事件边界契约。
