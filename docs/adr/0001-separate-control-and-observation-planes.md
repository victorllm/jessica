# ADR-0001: 分离控制面与观察面

- **状态**：Accepted
- **日期**：2026-12-29
- **决策者**：Jessica maintainers
- **相关文档**：`docs/Arch.md`、`CLAUDE.md`、`docs/archive/arch-eval-2026-12-29.md`
- **实现顺序**：P0-1 → P0-2 → P0-3 → P0-4 → P0-5
- **实现状态**：已完成（2026-12-29）

## 背景

Jessica 以“确定性、可验证证据、fail-closed 治理”为核心目标。当前实现中，`jessica-engine::EventPump` 名义上是观察者，但实际上同时承担了多种不同职责：

1. **控制职责**：在 `ToolCallStarted` 事件上运行 `Harness::check_guards`，命中后调用 `GovernanceState::trip` 并取消轮次。
2. **语义投影职责**：通过事件流重建 transcript，供 acceptance、最终 `TurnOutcome`、记忆和技能后处理使用。
3. **观察与副作用职责**：终端渲染、ACP `UpdateSink` 通知、sensor 执行和结果渲染。

这些职责经由一个有界且有损的 `broadcast` 通道串联，并共享同一个事件消费循环。由此产生以下结构性问题：

- `AgentLoop` 发出 `ToolCallStarted` 后立即执行工具，不等待 `EventPump` 完成 guard 检查。guard 是否阻止工具执行取决于任务调度时序，而不是执行前的同步约束。
- `EventPump::handle` 在 `ToolCallFinished` 中直接 `await harness.run_sensors`。慢速外部命令 sensor 会阻塞 pump 消费后续事件，可能填满广播通道并触发 lag。
- 开启持久化时，pump lag 会通过 `TurnJournal` 的 `PumpIntegrity` 实现调用 `fail_integrity`，使一个已经由生产者侧 journal 完整持久化的轮次变成 `TraceIncomplete`。这让“观察者丢失事件”错误地影响了“证据是否完整”。
- 当前 `StuckDetectionGuard` 在 `ToolCallStarted` 检查点接收的 `GuardContext.tool_call` 永远为 `Some`，而该 guard 将存在 `tool_call` 视为有进展，因此在引擎路径中几乎不会触发。检查点的语义需要先被测试和固定，不能仅把调用点从 pump 搬到同步路径。
- 即使将 guard 移出，`run_attempt` 仍依赖 pump 的 `SessionSnapshot` 提供 acceptance 和最终结果所需的 transcript；观察者仍然是轮次语义的事实来源。

该问题属于控制流与观察流的边界错误。继续通过增加广播容量、调整超时或局部加锁只能缓解症状，不能消除根因。

## 决策

Jessica 采用以下架构约束：

> **控制决策必须在工具产生副作用前同步完成；观察面只能投影、渲染和记录观察结果，不能决定工具是否执行，也不能改变轮次的语义结果或生产者侧 trace 的完整性。**

具体决策如下。

### 1. Guard 检查进入同步执行前路径

- `AgentLoop` 在每个模型轮次完成之后、任何工具调用被准入和执行之前，同步调用控制面检查点。
- engine 提供的检查点实现使用 guard 列表和当前治理状态构建 `GuardContext`；命中后通过 `GovernanceState::trip` 记录唯一的 `BudgetExceeded`、取消轮次并跳过所有工具。
- 顺序工具调用和委派批量调用必须使用同一检查点。批量委派必须在启动任何子 Agent 之前完成整批检查。
- `EventPump` 不再调用 `Harness::check_guards`，也不再通过 `governance.trip` 参与控制决策。
- `TokenCountingProvider` 和 `GovernedTool` 中已有的 token、超时、结果大小检查保留为纵深防御，但不得产生重复预算事件。

### 2. Runtime Transcript 是轮次语义的权威来源

- `run_attempt` 使用 `AgentLoop` 返回的结构化 transcript（`TranscriptRun`，包括 messages、终止原因和结构化计数）作为 acceptance、最终 `TurnOutcome`、记忆和技能后处理的输入。
- 补齐 resume 路径的结构化 transcript 返回能力，并调整 `Harness::run`，使其能在保留 hook 生命周期的同时返回任意运行结果，而不只返回 `SessionEndReason`。
- `EventPump` 不再通过 `SessionSnapshot` 为轮次语义提供 transcript。pump 仍可等待观察事件处理完毕以刷新渲染和协议输出，但该等待不得改变轮次结果。

### 3. Sensor 与观察回调不得阻塞事件消费

- 将 sensor 执行移出 `EventPump` 的事件消费循环，放入独立的观察 worker。
- 推荐使用有界队列 + 单 worker，保持原有一致性语义：每个完成的工具调用按注册顺序串行执行每个 sensor，且每个工具结果恰好触发一次 sensor。
- 队列容量至少覆盖当前预算允许的工具调用数量；溢出时作为观察面降级记录，不得反向导致轮次或 trace 失败。
- pump 退出时对 sensor worker 做有界 drain，超时只告警。
- 对 `TurnObserver` 和 `PumpConsole` 等同步宿主回调，明确“不得阻塞”的契约；若宿主实现不可信，则通过独立 writer 和有界队列隔离。

### 4. 区分证据完整性与观察完整性

- 生产者侧 `TurnJournal` 及其 SQLite 事务是 trace 完整性的权威边界：只有全部事件和 `turn_ended` 持久化后，轮次才可报告成功。
- pump 的广播滞后只表示观察面输出不完整，通过 `TurnOutcome::lagged` 暴露；开启 journal 时，pump lag 不再调用 `TurnJournal::fail_integrity`，也不再阻止 `turn_ended`。
- 等待 pump 终止事件保留有界超时；超时或 lag 只设置观察不完整并关闭观察任务，不改变轮次 `reason` 和 trace 完整性。
- 上层协议可选择更严格策略。例如 ACP 客户端不能接收被静默截断的 transcript，因此 ACP 适配器在 `outcome.lagged == true` 时继续取消 prompt 且不提交会话历史；这是协议层契约，不反向污染 engine 的证据语义。

## 不变量

实现完成后，以下不变量必须成立，并由行为测试保护：

1. **工具副作用前检查**：guard 命中时，工具实现和任何委派子 Agent 都不得执行。
2. **单次预算事件**：一个轮次最多记录一条 `BudgetExceeded`；终止事件只有一条。
3. **控制面不依赖观察者**：pump 延迟、阻塞、lag 或无订阅者时，guard 结果、工具执行与否、acceptance 和最终轮次结果不变。
4. **观察面不改变证据**：生产者 journal 完整时，pump lag 不产生 `TraceIncomplete`，不阻止 `turn_ended`。
5. **sensor 隔离**：慢 sensor 不阻塞 pump 消费事件，不因广播 lag 间接改变轮次结果，且每个工具结果恰好执行一次 sensor。
6. **顺序确定性**：工具调用顺序、guard 注册顺序、sensor 注册顺序和 trace 事件顺序保持确定。
7. **有界生命周期**：广播、sensor 队列和 pump 等待均有界；取消和关闭不会留下无界任务或永久等待。

## 后果

### 正面后果

- 治理决策不再受任务调度或观察者吞吐影响，满足 fail-closed 的执行前约束。
- 轮次语义与观察面解耦，acceptance、恢复和最终结果不再依赖有损投影。
- 慢 sensor、慢终端或慢协议客户端不会反向使持久化证据失败。
- `TurnOutcome::lagged` 具有单一、清晰的语义：观察面不完整，而非轮次或证据失败。
- 为后续将 CLI 观察逻辑、ACP、传感器和协议适配器独立演进提供结构基础。

### 负面后果与代价

- `EventPump`、`PumpIntegrity`、`TurnOutcome::lagged` 和 `TurnJournal` 的公共语义发生变化，需要一次明确的 `jessica-engine` 冻结 API 例外。实现时应尽量保留旧公开签名，通过内部构造器或兼容入口降低破坏性。
- 需要维护独立的传感器 worker 及其有界队列、drain 和关闭逻辑，增加少量生命周期复杂度。
- runtime transcript 与旧 pump 投影在取消、错误和工具调用超限路径下可能存在细微差异，必须通过对照测试重新固定契约。
- `StuckDetectionGuard` 的检查点语义需要先明确并通过行为测试固定；不能把现有不可达的检查逻辑机械迁入新路径。

### 迁移与回滚

- 按 P0-1 到 P0-5 的顺序实施；每个切片独立合并、独立回滚，不引入半迁移状态。
- P0-1 先建立同步 guard 门禁并移除 pump 控制职责；P0-2 再解除 pump 对语义 transcript 的依赖；P0-3 隔离 sensor；P0-4 才能放宽 pump lag 对 trace 的影响；P0-5 清理旧路径并固化文档与压力测试。
- 每个切片均保留行为回归测试；失败时优先回滚该切片，不将观察面重新接回控制路径。

## 考虑过的替代方案

### 方案 A：维持现状，仅增大广播容量或调整超时

拒绝。容量和超时只能降低竞态发生概率，不能保证 guard 在工具执行前同步生效，也不能消除慢 sensor 对证据完整性的影响。

### 方案 B：只在 `GovernedTool` 中执行所有 guard

拒绝作为唯一方案。`GovernedTool` 能处理参数、策略、审批和结果边界，但看不到模型轮次输出和完整的轮次上下文，也无法在委派批量启动前统一检查整批调用。`GovernedTool` 继续作为执行前后的纵深防御，而不是轮次级控制面。

### 方案 C：让 `AgentLoop` 直接依赖 `jessica-harness` 并内嵌 guard 实现

拒绝。`jessica-runtime` 只允许依赖 `jessica-core`，必须保持可独立测试的裸循环。控制门禁通过 runtime 提供的执行前回调/端口由 engine 适配实现，避免破坏层间依赖方向。

### 方案 D：每个 sensor 用 `tokio::spawn` 并发执行

不作为首选。虽然不会阻塞 pump，但会破坏 sensor 注册顺序和共享工作区访问的确定性，也缺少统一的有界生命周期。独立有界队列 + 单 worker 更符合 Jessica 的确定性优先原则。

### 方案 E：删除 `EventPump`

拒绝。终端渲染、ACP 更新、传感器报告和嵌入方观察仍然需要事件投影。正确的边界是让 pump 保持纯观察职责，而不是移除观察面。

## 实现切片

| 切片 | 交付结果 | 关键验收 |
| --- | --- | --- |
| P0-1 | 工具执行前同步 guard 门禁；pump 不再控制 | guard 命中时工具零执行；顺序/批量路径一致；单条 `BudgetExceeded` |
| P0-2 | Runtime transcript 成为轮次结果权威来源 | 观察面阻塞时 acceptance 和最终结果仍正确；resume 不重放 |
| P0-3 | 传感器移出事件消费热路径 | 慢 sensor 不造成广播 lag；每个结果恰好执行一次且顺序稳定 |
| P0-4 | 分离证据完整性与观察完整性 | journal 完整时 pump lag 不导致 `TraceIncomplete`；ACP 仍可 fail-closed |
| P0-5 | 固化不变量、清理旧路径、补压力测试和文档 | 全量测试、依赖边界检查、文档与不变量一致 |

## 验证方式

每个切片完成后运行：

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

涉及 engine 依赖边界时额外运行：

```bash
cargo tree -p jessica-engine --edges normal
```

并新增以下行为测试：

- guard 门禁：工具零执行、单次预算事件、顺序与委派批量路径。
- 观察隔离：慢 sensor/阻塞观察者下 pump 不阻塞、不产生意外 lag 或 `TraceIncomplete`。
- 语义解耦：pump 不可用时 acceptance、最终结果和恢复行为不变。
- 证据边界：journal 已提交 `turn_ended` 时 trace 验证成功，`lagged` 仅反映观察面状态。
- 生命周期：取消、关闭和异常退出时有界 drain，无后台任务泄漏。

## 实施结果（2026-12-29）

P0-1 至 P0-5 已按顺序落地：

- `AgentLoop` 新增同步 `PreToolGate`，`EnginePreToolGate` 在模型轮次结束后、任何工具执行前调用 `Harness::check_guards`；命中后预留唯一 trip，由运行时记录 `BudgetExceeded` 并跳过整轮工具，顺序与委派批量路径一致。
- `StuckDetectionGuard` 将“相同的工具名与参数 + 相同输出”视为无进展，不同工具调用仍视为进展，使检查点既可达又不误伤正常的多工具轮次。
- `Harness::run_with_output` 与 `AgentLoop::resume_with_transcript` 保留结构化运行结果；`run_attempt` 和 `run_turn` 使用 runtime transcript 作为 acceptance、最终结果与后处理的权威来源，不再读取 pump snapshot 作为语义输入。
- `EventPump` 不再检查 guard；工具结果经有界队列投递给独立 sensor worker，pump 在传感器阻塞时仍持续消费事件和投影终端。
- `TurnJournal` 的 `PumpIntegrity` 与 engine 的 `EnginePumpIntegrity` 只表达观察损失：广播 lag、观察超时或 sensor 队列溢出设置 `TurnOutcome::lagged`，不再调用 `fail_integrity` 或阻止 `turn_ended`；ACP 仍依据 `outcome.lagged` 保持 fail-closed。
- 新增 runtime、engine 和 pump 行为测试，覆盖同步门禁零执行、批量委派拦截、stuck 重复调用、观察滞后下 acceptance transcript 完整性、journal 完整 trace 在 pump lag 下关闭、慢 sensor 不阻塞终端投影。
- 更新 `docs/Arch.md`、`docs/archive/DESIGN.md`、`jessica-engine`/`jessica-runtime` 文档以及相关源码注释。

验证命令：

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo tree -p jessica-engine --edges normal
cargo run -p jessica-engine --example governed_turn
```

全部通过。
