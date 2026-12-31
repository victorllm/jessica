# Jessica Deferred 待办

> 本文档是 Jessica 的当前 Deferred backlog，也是唯一持续维护的 Deferred 来源。
> 历史计划与任务执行日志见 `archive/PLAN.md`，当前路线图见 `ROADMAP.md`。

## 管理规则

- 每条目必须带状态/日期标记：`[open YYYY-MM-DD]`、`[done YYYY-MM-DD]`、`[superseded YYYY-MM-DD]`、`[stale YYYY-MM-DD]`。
- 新条目按登记日期标为 `[open]`，并写清触发背景、恢复条件或验收方向。
- 每个发布版本复核一次：
  - 已实现 → 标记 `[done]`，并在条目内链接实现记录；
  - 不再适用 → 标记 `[superseded]`，注明替代方案；
  - 仍未处理且超过 180 天未复核 → 标记 `[stale]`，说明保留或删除理由。
- 不得继续在历史 `archive/PLAN.md` 中追加 Deferred 条目；新条目一律写入本文档。

## 导入说明

下列条目于 2026-12-31 从 `archive/PLAN.md` 的历史 Deferred 段一次性导入。除少数可确认的条目已标为 `[done]` / `[superseded]` 外，其余暂标为 `[open]`，尚未逐条对照当前实现复核；下一次发布复核时需逐条更新状态，避免“文档即历史日志”继续膨胀。

---

## 条目

- [ ] **[open 2026-12-31]** Task 13.1 设计发现（不在 13.1 实现）：`delegate_task` 的超时嵌套目前只在 CLI 校验（child `[delegation].timeout` < parent tool timeout）。engine 作为公共嵌入入口不校验该不变量；若 embedder 让 parent tool timeout 更短，外层 `GovernedTool` 超时会丢掉在途 child future，而父循环继续运行并以 `Completed` 收尾，journal 会因 open child 拒绝关闭 turn（13.2 的闭合路径只覆盖非正常父终止）。若要让 engine 自身守住该不变量，需单开 Task 决定在 engine 配置/委派校验中加入父工具超时，或提供可取消的工具执行钩子；未获批准前不得改冻结 API。
- [ ] **[open 2026-12-31]** Task 13.1 设计发现（既有问题，不阻塞 13.2–13.4）：journal 的 child bracket key 是 `(child_session_id, call_id)`，不含 attempt。同一 turn 的两次 acceptance attempt 若生成相同 task/tools（相同 `child_session_hash`）且使用相同 parent call id，会被判为 “started twice”。13.3 的 sibling 并发不触发（同一消息内 call id 不同），只有跨 attempt 复用才触发。若需修复，须单开 Task 决定 key 是否加入 attempt，并评估 verify/replay 分组与旧 trace 兼容。

- [ ] **[open 2026-12-31]** Phase 14 规划拆分（2026-12-07）：签名/TSA 从原 v0.16.0 候选拆到 v0.17.0。原因：需要新增 crypto crate、算法与密钥生命周期、外部时间戳信任模型，属于独立安全立项；v0.16 先固定 tombstone canonical digest 与 bundle v2，使后续签名不必重做格式。恢复条件：用户批准 G3 并单开 Task。
- [ ] **[open 2026-12-31]** Phase 14 规划拆分（2026-12-07）：自动 retention/GC 定时器不在 v0.16.0；先证明手动 `trace prune` 的语义、崩溃安全与审计兼容，再单开 Task 设计守护进程或启动时自动 prune。
- [ ] **[open 2026-12-31]** Phase 14 规划拆分（2026-12-07）：memory/skills/artifacts/ACP 索引的全量隐私删除不在 v0.16.0；`trace forget` 仅覆盖 trace + legacy event evidence，其他存储的硬删除须单开 Task 定义跨存储事务与引用检测。

- [ ] **[superseded 2026-11-29]** Phase 12（2026-11-28 规划，2026-11-29 完成；v0.13.0 已发布）：上下文窗口治理与长任务可验证性。用户已确认版本主题对调：v0.13.0 先补上下文窗口/长任务短板，v0.14.0 再做多 Agent 治理与子轨迹可验证。12.1 已完成（2026-11-28）：`[context]` 配置、每轮预算快照、保守估算、usage 校正与 `tracing` 观测。12.2 已完成（2026-11-29）：最老连续已完成 turn 的摘要式压缩、tool 对完整性、前缀/最近 turn 保留、fail-open、无递归摘要与 disabled 零调用。12.3 已完成（2026-11-29，core v4 已批准）：`ContextCompressed` trace-only 证据与 `trace verify --replay` 确定性重建，压缩收紧为有 trace sink 才运行。12.4 已完成（2026-11-29）：固定前缀字节稳定、Anthropic 显式缓存 opt-in、cache usage 仅 tracing、不改 `TokenUsage`。12.5 已完成（2026-11-29）：30+ turn 脚本化 SSE E2E 覆盖多次压缩/fail-open/大工具结果 artifact/resume/trace verify，CLI 与 ACP 默认关闭回归，README/Arch 限制说明。12.6 已完成（2026-11-29）：v0.13.0 已通过 PR #54 合并、tag `v0.13.0` 与 Release workflow 发布（run 46217916354）；12.7 的 9.3b/9.7b 依赖审批，未实施且不阻塞本版。压缩仍默认 disabled。详见 Phase 12 章；各 Task 仍须逐个确认后实施。
- [ ] **[open 2026-12-31]** Task 12.5 发现（既有行为，不在 12.5 修复）：one-shot CLI 在 `main` 中经 `std::process::exit` 退出，不会 drop `EventStore`，文件库因此留下非空 `-wal` sidecar；紧接着运行 `jessica trace verify` 会被只读审计以 `PendingWal` 拒绝。当前 E2E 先以读写方式重开事件库完成 checkpoint 再审计。若要让“运行后立即审计”无需人工步骤，需单独 Task 选择在 exit 前显式 checkpoint，或调整审计入口的 WAL 契约（后者需重新评估 `immutable=1` 的只读语义）。

- [ ] **[superseded 2026-11-28]** Phase 11（E0、E1a–E1g、E2、E3a–E3b、E4 与 E5 已完成）：`jessica-engine` 受治理运行时抽取。2026-11-28 用户确认方向并要求作为候选写入 `PLAN.md`，随后完成 E0 行为基线；E1 获授权后按计划拆分，E1a 已交付 crate/API/端口/配置骨架，E1b 已交付 engine 侧 `PolicyV2`/`ArtifactStore`/`ResultManager`/`GovernanceState`/`GovernedTool` 与最小 `run_turn` 垂直切片，E1c 已交付 `EventSink` 兼容面、`ToolPolicy`/`ToolResultManager` 端口与 CLI 治理适配层，E1d 已交付 descriptor 元数据迁移、CLI/engine patch 解析等价性测试与 engine artifact retention/GC；E2 已交付 journal/pump/EventRecorder 迁入、`TraceStore` 与 `TracePolicy::Required`；E3 按 E3a/E3b 拆分，E3a 交付 engine 侧 `run_turn_request`/`resume_turn`、acceptance、memory/skills 后处理与固定初始消息顺序，E3b 交付 delegation、CLI 委托与 config 拆分；E4 交付 CLI/ACP 单一装配，删除 `events`/`pump`/`replay` 垫片并把离线 replay 迁入 engine；E5 冻结 engine 公共 API，新增 3 个 `compile_fail` doctest、公开示例与 `cargo tree` 依赖检查。E1e 已完成（2026-11-28）：`policy simulate` 改用 engine `PolicyV2` 并删除 CLI 重复实现；E1f 已完成（2026-11-28）：catalog profile 表与过滤归 engine（workspace 0.12.0）；E1g 已完成（2026-11-28）：artifact sidecar v1、`ResultManager`/`ReadArtifactTool` 归 engine，CLI `artifacts.rs` 已删除。CLI 已依赖 engine 并通过 ports 复用 engine 的治理顺序；仅保留 catalog 候选装配/hidden reason 的宿主实现，E1 已完成。E5 已于 2026-11-28 完成；冻结后 engine API 变更需单开 Task。详见 Phase 11 章；engine 现为 CLI/ACP 唯一受治理 turn 路径。
- [ ] **[open 2026-12-31]** Phase 10 Web Search（2026-11-22 用户决定暂缓）：当前没有 Brave Search API key，10.1a/10.1b 均未开始。暂缓期间不得向 `jessica-tools` 增加 `reqwest`/`tracing` 引用，不得新增 `web_search` 工具、配置、审批项、测试或文档承诺。恢复条件：用户提供可用 Brave API key，或明确选择 SearXNG endpoint/自托管方案，并重新确认后端顺序、审批与父 Agent 隔离边界；恢复后仍按 Phase 10 的两个 Task 拆分验收。
- [ ] **[open 2026-12-31]** Task 9.1 的系统提示仍展示完整 `policy.allowed_tools`，而不是 Catalog 的 profile 过滤后暴露集。窄 profile 下模型可能在提示中看到未暴露名称并尝试调用，随后得到 `unknown tool`。若要求提示与 schema 严格一致，需把按 turn 构建的 exposed 集传入 `initial_messages`，并决定 WASM/MCP/委派名称在提示中的呈现方式；不在 9.1 顺手改。
- [ ] **[open 2026-12-31]** Task 9.1 的 per-tool `timeout_ms`/`max_args_bytes` 只覆盖 `read_file`、`write_file`、`bash` 三个原生工具；WASM manifest、MCP server 与 `delegate_task` 尚无独立 per-tool 配置，仍分别受 manifest 限额、MCP 固定边界和委派 limits 约束。若需要统一配置面，需单开 Task 扩展 `[tools]` 并定义第三方工具的默认来源。
- [ ] **[open 2026-12-31]** Task 9.1 的 descriptor `version` 对 WASM 固定为 `manifest-v1`、对 MCP 固定为协议日期，未读取 manifest 或 server 自报版本；`schema_bytes` 只统计 host 侧 canonical schema，不含 provider 可能追加的包装。若需要版本审计或 provider 级字节预算，需定义来源契约。
- [ ] **[open 2026-12-31]** Task 9.1 的 `tools list/inspect` 会编译配置中的 WASM manifest（与 turn 一致），manifest 损坏时命令失败；这与 `jessica config` 完全不触碰 wasm 的行为不同，属于有意取舍，但尚无绕过编译的纯元数据检查模式。

- [ ] **[open 2026-12-31]** Task 9.0 未把 effective config 或 preset 名写入 trace。冻结的 `jessica-core` `TracePayload` 没有承载配置快照的变体；用 `TurnStarted.messages`、普通 `AgentEvent`、`Gap` 或 `ChildAgent` 夹带配置会破坏审计语义、replay parity 与 bundle/digest 契约。若需要，须单开 Task 并明确批准 core 公共 API/schema 变更：新增配置 payload 或包络字段、版本号、旧 reader 拒绝规则、verifier/digest/export/bundle 兼容性、敏感配置脱敏与保留策略；不得在 CLI 侧静默编码。

- [ ] **[open 2026-12-31]** Task 9.0 的默认 trace 把事件库放在 workspace root 的 `.jessica/events.db`；仓库根运行示例时会把完整会话写入仓库内目录（已加入 `.gitignore`，但不等于隐私保护）。该库、ACP 索引与导出 bundle 仍无保留期、字段脱敏、文件权限收紧或物理删除。若需要生产级默认安全，须单开 Task 定义 0600/0700 权限、umask 行为、保留期/GC、隐私删除与 append-only 审计契约的取舍；不得在 9.x 顺手修改 schema/删除路径。

- [ ] **[open 2026-12-31]** Task 9.0 的 `jessica config` 输出未带 schema/version，字段集合由 `Serialize` 派生，适合人工审计而非稳定机器契约；preset 目前只补 `policy.allowed_tools`，`ci`/`lab` 与 `dev` 的工具集相同。若需要 CI 消费该 JSON 或让 preset 覆盖更多默认（预算、超时、memory/skills 安全上限），须单开 Task 定义版本化 schema、兼容策略、preset 变更影响面与“preset 不自动启用副作用子系统”的边界。

- [ ] **[open 2026-12-31]** Task 9.0 的默认事件库路径相对启动 workspace root；`install.sh` 生成配置时仍显式写 `$JESSICA_HOME/events.db`，Paseo 启动的 ACP 因此不受默认路径影响。其他调用方若依赖“未配置 `[events]` 即无持久化”，必须显式设置 `profile.trace = "off"`；后续若改变默认路径或迁移到平台数据目录，须单开 Task 处理兼容与数据搬迁。

- [ ] **[open 2026-12-31]** Trace Integrity v2（2026-11-17 规划）的包络与存储部分已由 Task 7.1（2026-11-18）交付，生产者侧无损记录由 Task 7.2（2026-11-18）交付：新增 additive `TraceEvent` 包络、`trace_events`/`trace_heads`、事务内 legacy+trace 双写、fail-closed、acceptance 事件归属与 `Resumed` 轨迹，未修改 `AgentEvent`；`EventSink` + `TurnJournal` 保证成功 turn 的全部生产事件与 `TurnEnded` 在返回前提交，pump 不再写 trace，`Gap` 变体保留但 CLI 不再产生。事件模型 v2 已由 Task 7.3（2026-11-19）交付：`SessionStarted.messages`、`RoundStarted`/`RoundFinished`（含 usage）、`PermissionDecided`、`ChildSessionStarted`/`ChildSessionEnded`，`TRACE_SCHEMA_VERSION=2` 且 v1 可读；permission/child 生命周期仅写 trace（不镜像 legacy），子会话内部轨迹当时未持久化，后由 Task 8.6 以 v3 嵌套证据补齐。trace verify CLI 已由 Task 7.4（2026-11-19）交付：`jessica trace verify --turn/--all` 以只读方式打开事件库，校验结构、v2 语义和 trace↔legacy 镜像，支持稳定 JSON 报告与 `--allow-open`；默认不执行 replay。单 turn 执行一致性已由 Task 7.5（2026-11-19）交付：`trace verify --turn ... --replay` 用 trace 自身的 `SessionStarted.messages` 与录制事件重建每个 fresh attempt，驱动真实 `AgentLoop` 并逐事件比较；仅覆盖 closed v2 fresh、Completed/Error/MaxRounds，trace-only 与 CLI governance 事件排除，其他轨迹显式 unsupported。子 Agent 内部轨迹已由 Task 8.6（2026-11-19）交付为 v3 嵌套证据。仍暂缓/未实现：trace 保留/GC 与隐私删除（8.7 候选）、fsync/掉电级持久性、v1→v2 混合 legacy 流 replay（见下方 replay 条目）、子 Agent replay 与子 provider 调用/工具结果可复现性（8.6 只记录并验证嵌套证据，不重放子执行）、跨 turn 聚合摘要之外的签名/TSA；replay/resume 仍只读 legacy 事件流，trace 不是 recovery 的唯一来源。上述各项须单开 Task。
- [ ] **[open 2026-12-31]** Task 8.6 的子轨迹严格校验只在 turn 含 `ChildAgent` 时启用；纯生命周期 v3 trace（旧生产者或手工证据）仍按 v2 规则通过。若要强制所有 v3 生产者必须携带子轨迹，需升级版本策略或新增显式模式，不能把缺失证据当作合规。
- [ ] **[open 2026-12-31]** Task 8.6 的 `--replay` 仍忽略 `ChildAgent`，不执行子 Agent，因此只证明父事件流可复现，不证明子 provider 请求、子工具结果或子 timeout 可复现。若要验证子执行一致性，需单开 Task 定义子 replay 的脚本、预算与 timeout 语义。
- [ ] **[open 2026-12-31]** Task 8.6 不记录子 Agent 的独立预算/超时配置，父 `ChildSessionEnded` 只有 reason 与计数；无法从 trace 审计实际限额值。若需要，须扩展 trace schema 并保持 v1–v3 兼容。
- [ ] **[open 2026-12-31]** Phase 7 后续 P2 候选（2026-11-17 规划，暂缓，不属于当前 Phase 7 范围）：执行安全。bash/CommandSensor/CommandAcceptanceCheck/MCP 子进程的进程组终止与超时；文件工具 TOCTOU（openat2/cap-std 等需依赖审批）；Permission v2（allow_always/reject_always、作用域/撤销/审计）；WASI 确定性时钟/随机；密钥脱敏。
- [ ] **[open 2026-12-31]** Phase 7 后续 P3 候选（2026-11-17 规划，暂缓，不属于当前 Phase 7 范围）：能力扩展。edit_file/apply_patch/grep/glob/list_dir；Anthropic prompt caching/thinking/image；MCP resume/HTTP-SSE、per-session workspace；memory/skills 显式写入与真实 embedder。
- [ ] **[open 2026-12-31]** 可观测性仍按 2026-11-14 的决定暂缓，不因本次 Phase 7 规划重启。
- [ ] **[open 2026-12-31]** 说明：以上三块只做优先级归组；与下方既有 Deferred 条目重复之处，以既有条目为准，且各项仍须单开 Task。

- [ ] **[done 2026-11-19]** （已由 Task 8.1 于 2026-11-19 修复；main CI 需在提交/PR 后确认全绿）Task 7.0a 记录的 `shutdown_e2e::sigint_on_an_idle_repl_exits_130_without_creating_a_turn` 间歇失败（run 44302009658：退出码 130 正确但 stderr 缺诊断行；run 44431198725 同因）。根因是 `on_signal` 先记录 signal/取消 root、后写 `eprintln!`，`main` 可在诊断写出前退出；现已改为先写并 flush 诊断、后提交状态，并新增 20 轮真实进程压力测试防回归。

- [ ] **[open 2026-12-31]** Anthropic Provider 暂不支持 Prompt caching（cache_control）、thinking block 与多模态 image block；未知 content block 目前按 Other 忽略（thinking/image 内容不会进入 LlmEvent），若需要这些能力须单开 Task。
- [ ] **[open 2026-12-31]** TokenBudgetGuard 的计数已由 CLI 的 TokenCountingProvider 接入，但依赖 Provider 在 LlmEvent::Done 报告 usage；Provider 未报告 usage 时无法计费或限额。若需在 runtime 内强制，必须先单开 Task 修改冻结契约或事件模型。
- [ ] **[open 2026-12-31]** jessica-memory 当前只实现 EventStore（SQLite 事件日志）；core 的 MemoryStore Trait（分层记忆）尚未实现，留待 Phase 5。EventStore 为同步 API，异步调用方必须使用 spawn_blocking；SQLite 的 append 目前单连接串行，跨进程并发写入依赖 SQLite 锁，已设置 5s busy_timeout，但仍未启用 WAL 或迁移机制。
- [ ] **[open 2026-12-31]** WasmInstance 支持 `() -> i32` 与 BufferAbi 的 alloc/invoke 调用；尚无 component model、typed values、dealloc 或有状态复用。WasmTool 的 ABI 固定为 JSON bytes + 高 32 位长度/低 32 位指针的 packed i64；需要更丰富接口时应单开 Task，避免在适配器里扩协议。
- [ ] **[open 2026-12-31]** WasmEngine/WasmModule/WasmInstance 仍是同步 API（load_file 使用 std::fs，wasmtime-wasi 的 p1 同步 shim 在 Tokio worker 上执行 WASI hostcall 会 panic）。WasmTool::load 与 execute 已分别放在 CLI 启动时和每次调用的 spawn_blocking 中；其他调用方必须遵守同一约束。
- [ ] **[open 2026-12-31]** jessica-sandbox/tests/fixtures/build.sh 与 examples/plugins/echo/build.sh 均依赖 wasm-tools（当前环境未安装）；预编译 .wasm 已提交且测试不依赖该工具，示例 .wasm 由缓存的 wat crate 生成。
- [ ] **[open 2026-12-31]** manifest 的 permissions 使用 deny_unknown_fields，write_dirs 等未知权限在加载期被拒绝，当前没有写权限表示；参数与输出只做 JSON 语法校验，未按 manifest schema 做 JSON Schema 校验（需新增依赖，单开 Task）。
- [ ] **[open 2026-12-31]** 每次 instantiate、alloc、invoke 都各创建一个 watchdog OS 线程并 join；WasmTool 一次 execute 至少启动 3 个线程。高频工具可考虑共享 epoch ticker，但需重新验证并发安全。
- [ ] **[open 2026-12-31]** wasmtime epoch 是 Engine 级共享状态；WasmTool 已用每工具 Mutex 串行化自身调用，但多个 WasmTool 不应共享同一 Engine（当前每个 manifest 独立 WasmEngine，CLI 无此问题）。若未来共享 Engine，需引擎级串行化或每调用独立 Engine。
- [ ] **[open 2026-12-31]** WASI 默认使用宿主时钟与随机数；若 wasm 工具结果需要参与确定性重放，需要单开 Task 注入确定性 clocks/random，不能依赖宿主环境。
- [ ] **[open 2026-12-31]** SandboxPolicy 的 guest_path 仍未校验；WasmTool manifest 已要求绝对 guest path。只读性由 FsPerms::ReadOnly 强制，API 不存在授予写权限的路径。WASI preview 1 本身没有创建 socket 的接口，网络在无 preopen fd 时结构性不可达，allow_tcp/udp(false) 作为额外防线保留。
- [ ] **[open 2026-12-31]** WasmTool 每次 execute 新建实例，插件无法跨调用保存状态；需要有状态插件时应单开 Task 设计实例生命周期与恢复语义。
- [ ] **[open 2026-12-31]** CLI 的 GovernedTool 超时是外层 tokio timeout；若 manifest 的 wall_timeout_ms 大于 CLI tool_timeout_ms，超时后 spawn_blocking 任务不会被取消，会继续运行到 sandbox 墙钟结束。配置上应保持 manifest 墙钟不超过 CLI tool_timeout；若需强制截断，需在 sandbox 暴露取消句柄。
- [ ] **[open 2026-12-31]** WasmTool 的 max_result_bytes（manifest）与 CLI ResultSizeGuard 的 budget.max_result_bytes 独立生效，两者取先触发者；配置时需同时留意。
- [ ] **[open 2026-12-31]** Harness::run 仍不会自动执行 Guards/Policy；CLI 已在 ToolCallStarted / authorize_tool_call / GovernedTool 中显式接入。后续新增入口（TUI、服务端等）需复用这套装配，或单开 Task 设计统一 executor，且不得破坏 harness→core 单向依赖。
- [ ] **[open 2026-12-31]** Harness 的 broadcast 通道有界（CLI 使用默认 1024）；Hook 或 EventPump 处理慢时会 lag 并漏事件。EventPump 目前只告警，漏掉 ModelDelta 会导致 acceptance transcript 不完整。若治理要求“每个事件必达”，后续需改为同步回调/独立无界队列并定义背压。
- [ ] **[open 2026-12-31]** CLI REPL 每次输入仍开启全新 session；`--resume` 只恢复中断的同一个 loop，不能与 prompt 组合，因此跨输入对话历史仍未实现。
- [ ] **[open 2026-12-31]** 恢复所需的初始 user/system messages 现由 `SessionStarted.messages` 事件承载（Task 7.3），`sessions.messages_json` 作为 v1 兼容回退并在 7.3 继续双写；两者冲突时 fail-closed。若未来要停止双写并删除侧表，需单开 Task 定义旧库迁移、只读回退路径与回滚策略。
- [ ] **[open 2026-12-31]** 事件流现已包含显式 round 边界（Task 7.3 的 `RoundStarted`/`RoundFinished`），`recover_session` 优先使用显式轮次；v1 事件流仍按启发式计数，连续两个都不产生文本、只请求工具的模型回合在旧流中不可区分，因此 v1 恢复的 `rounds_completed` 可能低估（resume 可能多获得一次模型调用），不会高估。删除 v1 启发式前必须先定义旧库兼容策略（单开 Task）。
- [ ] **[open 2026-12-31]** `--resume` 目前不允许与 prompt 组合；已终结的 session 只能读取记录 reason，不能据此开启新的用户回合。若需要“恢复后继续对话”，应以新 session + 旧 messages 重新开始并单独定义语义（单开 Task）。
- [ ] **[open 2026-12-31]** 恢复路径直接调用 `AgentLoop::resume`，不经过 CLI 的 acceptance 重试编排；中断会话恢复完成后的验收检查语义尚未定义，需单开 Task。
- [ ] **[open 2026-12-31]** EventPump 只在存在 current session 时持久化事件；AcceptanceRunner 在两个 attempt 之间发出的 AcceptanceFailed 没有归属 session，因此不会写入事件库。若要求完整审计，需要为 turn 级事件建立 outer session 归属或显式 session 关联（单开 Task）。
- [ ] **[open 2026-12-31]** 恢复流的事件持久化依赖 EventPump 的 broadcast 接收；通道 lag 或丢事件时，恢复所需的尾部事件也会缺失（与 transcript 风险相同）。若要强一致，需同步持久化 hook 或改事件总线。
- [ ] **[open 2026-12-31]** 恢复时 `rounds_completed` 只来自事件流；若原 session 的 max_rounds 很小且末尾批次已用尽预算，resume 会正确发出 BudgetExceeded + SessionEnded；但若 checkpoint 之后用户修改了配置（例如增大 max_rounds），恢复会使用新配置，不保证与原计划一致。
- [ ] **[open 2026-12-31]** replay 只重建 AgentLoop 层的事件流：CLI 治理发出的 PolicyDenied、AcceptanceFailed 以及 token/result-size 导致的 BudgetExceeded 不会重新生成；它们对循环的影响已经体现在记录的 ToolResult 与终止原因中。若需要完整 turn 级治理重放，必须重新设计 CLI 装配并解决命令 sensor/acceptance 的外部依赖（单开 Task）。
- [ ] **[open 2026-12-31]** 技能任务队列（5.2.2b）当前采用方案 B：job 状态只存 skills.db、不在事件流；resume 的入队幂等依赖 skills.db 唯一索引，事件流无法恢复 job 状态。若未来要求 resume 完全由事件流确定性决定，需单开 Task 迁移到方案 A：在 core 新增 SkillJobEnqueued/SkillJobCompleted 及 payload、实现 rebuild_from_events 物化、resume 改读事件流/物化视图、replay 跳过物化；core 变更必须单独 review。
- [ ] **[open 2026-12-31]** `LlmEvent::Done` 的 TokenUsage 已由 Task 7.3 的 `RoundFinished.usage` 记录（provider 未报告时为 `None`）；replay 对显式 usage 原样输出，对 v1 流合成 `Done{usage: None}`。若 Provider 不报告 usage，token 计费仍无法重放或校验；需要在 Provider 契约层强制或补算（单开 Task）。
- [ ] **[open 2026-12-31]** replay 要求事件流以 SessionEnded 结尾，只支持 Completed、Error 与 max-rounds BudgetExceeded；Cancelled、AcceptanceFailed 以及中断的流会被拒绝（中断恢复用 --resume）。若需要重放中断会话，应先定义“无终态时如何合成终态”。
- [ ] **[open 2026-12-31]** v1/v2 混合 legacy 流 replay 尚不支持：v1 会话被 v2 build `--resume` 后，事件流前半段是无显式 round 的 v1 词汇，后半段从首次 `RoundStarted` 起是 v2 词汇；replay 检测到同一流内 round 词汇切换会拒绝，而不是猜测边界。若需要支持，必须单开 Task 定义混合流的 round 归属、v1 前缀的 usage 缺失输出与逐字节复现规则；不得仅按“首个 RoundStarted”切换而破坏现有纯 v1/v2 流的精确 replay。
- [ ] **[open 2026-12-31]** replay 输出为紧凑 JSONL，每行一个 AgentEvent，不含 seq/timestamp；事件顺序隐含在行序中，消费者不应依赖文件元数据做确定性判断。
- [ ] **[open 2026-12-31]** Task 5.1.5 的 `[memory].write_policy = "explicit"` 只定义为“不自动写入”；显式记忆写入入口（CLI 命令或工具）尚未设计，需单开 Task，且不得用 LLM 判断何时写入。
- [ ] **[open 2026-12-31]** SqliteMemoryStore 对重复内容写入直接返回 Ok，不补写向量：若首次写入时 embedding 失败、之后再次写入相同内容，不会重试生成 vector。若要支持补偿，需要让 MemoryLog::append 返回已有条目 id（会改变 5.1.1 API）或新增只读查询接口，留待需要时单开 Task。
- [ ] **[open 2026-12-31]** replay 通过容量 1024 的 broadcast 通道收集事件，超大 session 可能因 lag 报 EventLag；如需支持任意长度，应改为同步观察者或可配置容量。
- [ ] **[open 2026-12-31]** replay 事件流是运行时事件的再序列化，不是对 Provider 原始请求/响应的逐字节录制；若要审计原始响应，需要额外记录 provider wire log（单开 Task）。
- [ ] **[open 2026-12-31]** 文件工具的路径校验存在 TOCTOU 竞态（canonicalize 与实际读写之间路径可被替换），需 Phase 2 policy / Phase 3 sandbox 进一步约束。
- [ ] **[open 2026-12-31]** bash 超时只杀死直接子进程，不杀进程组，后代进程可能残留；后续可考虑 process group / setsid。
- [ ] **[open 2026-12-31]** CLI 的 token 预算按整个 turn（含所有 acceptance attempts）累计；tool timeout 与 result size 按单次调用；max_rounds 仍由 runtime 按单 attempt 计数，验收重试会重置。若需要跨 attempt 的全局 round 预算，需单开 Task。
- [ ] **[open 2026-12-31]** StuckDetectionGuard 已在每次 attempt 前 reset；但 CLI 只在 ToolCallStarted 检查，且 GuardContext 携带 tool_call，guard 把任何工具调用视为进展，因此纯工具循环实际由 max_rounds 兜底，Stuck 很难触发。调整该 guard 的“进展”语义需另开 Task，避免修改 Task 2.2 已验收行为。
- [ ] **[open 2026-12-31]** SensorPipeline 与 AcceptanceRunner 仍不会被 Harness::run 自动驱动；CLI 已通过 EventPump 在 ToolCallFinished 运行 sensors、在 attempt 结束后驱动 acceptance。其他消费方需自行接入。
- [ ] **[open 2026-12-31]** Acceptance transcript 由 EventPump 从 AgentEvent 重建（ModelDelta/ToolCallStarted/ToolCallFinished/SessionEnded），未改 runtime 返回类型；广播 lag 时 transcript 可能不完整。
- [ ] **[open 2026-12-31]** 同一 turn 的每次 acceptance attempt 都发出自己的 SessionEnded；CLI 最后再发一个 outer SessionEnded 承载最终 reason（如 AcceptanceFailed），并抑制被预算覆盖的内层 Completed/Cancelled。消费方需按 session_id 区分 attempt 与最终 turn。
- [ ] **[open 2026-12-31]** CommandSensor 与 CommandAcceptanceCheck 均直接运行配置命令，暂无超时；AcceptanceCheck 的输出截断到 8 KiB，但 CommandSensor 无输出上限，挂起的检查命令可无限阻塞。需要单开 Task 增加超时与进程组清理。
- [ ] **[open 2026-12-31]** Allowlist 拒绝会以错误 ToolResult 返回并继续会话，而不是终止；Task 2.4 的“越权工具被拒”通过 PolicyDenied 事件 + tool error 观察。若要求拒绝即终止，需调整 Policy 语义。
- [ ] **[open 2026-12-31]** 真实 API key 联调仍待进行：Task 7.0c 已把示例 acceptance 夹具移到 `examples/typo.md` 并直接验证“首次失败→修正后通过”，但尚未用真实模型跑完整 governed demo。
- [ ] **[open 2026-12-31]** Task 5.2.4 的 `SkillJob` 直接携带 `DistillSource`，而 5.2.2b 的 `skill_jobs.source_json` 保存的是已转义/已预算的内容字段。5.2.6 的 CLI 适配器需要一条从 `source_json` 重建 `DistillSource` 的路径（例如新增 `DistillSource::from_persisted` 或等价构造函数），且不得再次执行 `escape_untrusted` 或预算截断，否则会二次转义并破坏 `to_untrusted_block` 的字节稳定性；该 API 若加入 5.2.3 模块应由 5.2.6 显式实现并测试。
- [ ] **[open 2026-12-31]** 子 Agent 轨迹目前不持久化（5.3 的 v1 折中）：父事件流只有 `delegate_task` 的调用与结果，子会话的模型增量、工具调用与终止原因均丢弃，因此子轨迹不可 replay、不可审计、也无法从 checkpoint 恢复。若要保存子会话，需新增子 EventStore、父子 session 关联（含父/子 trace 关联；当前 `child_session_hash` 只由 task + narrowed tools 派生，不含父 session id）以及 replay/resume 的边界规则；5.3.6 候选，必须先定义事件模型与存储 schema，不得把子事件混入父事件流。
- [ ] **[open 2026-12-31]** 5.3 v1 只支持单层委派；嵌套委派被 `narrow_tools` 结构性禁止。若未来允许嵌套，需单开 Task 定义深度上限、权限链传递（每层只能收窄）、父 token/工具调用预算切分、循环检测、子会话 EventStore 与失败语义；不得仅删除 `delegate_task` 过滤就放开。
- [ ] **[open 2026-12-31]** 5.3 v1 子 Agent 不加载 WASM 工具；`narrow_tools` 与 CLI factory 双重排除。未来若允许子 WASM 实例，需单开 Task 验证每子实例独立 guest 状态/fuel/epoch、模块重复加载的性能与失败隔离、以及不得复用带 Mutex 的 `WasmTool`；当前共享实例会破坏“子 Agent 间不共享可变状态”。
- [ ] **[open 2026-12-31]** 5.3 将子工具超时固定为 5000ms，未提供配置项。若未来需要独立配置，需单开 Task 增加 `delegation.child_tool_timeout_ms`，并在配置加载期验证 `child_tool_timeout_ms < delegation.timeout_ms < budget.tool_timeout_ms`，同时保留默认值不变；不得在运行期按模型输入动态调整。
- [ ] **[open 2026-12-31]** 5.4.5 的优雅关闭通过取消当前 turn 产生 `SessionEnded(Cancelled)`，该终态在当前恢复语义下不可 `--resume`；第二次信号强制退出会放弃 skill drain。若需要“可恢复关闭”（先持久化 checkpoint 并以非终态结束，后续 `--resume` 继续），需单开 Task 定义 checkpoint 事件、Cancelled 的恢复语义与 drain 中断后的 job 恢复规则，不能在 shutdown 路径顺手修改恢复语义。SIGHUP 等其他信号仍未处理；需要时单开 Task。
- [ ] **[open 2026-12-31]** 5.4.5 只处理 SIGINT/SIGTERM，且信号监听仅在 CLI Turn/REPL 路径安装；`skills` 子命令、replay 等短路径不安装监听，进程按默认信号处置退出。若这些路径也需要优雅关闭，需单开 Task 统一入口。
- [ ] **[open 2026-12-31]** Task 5.5 可观测性（OTLP 导出、会话回放可视化）暂缓：2026-11-14 用户决定暂时放弃设计/实现。未新增依赖、未修改 jessica-core、未落盘设计文档。若重启，须先 review OTel 依赖方案（官方 SDK vs 手写 OTLP/JSON）、遥测脱敏边界与查看器只读 API，并单开 Task；不得在 5.1–5.4 或收尾工作中顺手实现。
- [ ] **[open 2026-12-31]** ACP-5 已补齐 stdio MCP（`session/new` 启动、initialize/tools/list/tools/call、namespaced 工具经 Policy/Guard、close/delete/process shutdown 回收子进程、env 脱敏）。HTTP/SSE MCP 仍返回 `-32602`，`session/load`/`resume` 对非空 `mcpServers` 仍拒绝；若需 HTTP/SSE transport、凭据代理或恢复时重建 MCP 配置，须单开 Task 定义客户端、凭据管理与失败语义，不得在 ACP-5/7 上顺手扩展。
- [ ] **[open 2026-12-31]** ACP-5 的 MCP 上限固定（每 session 8 servers/256 tools、4 MiB line、10s initialize/discovery、60s 内部 tools/call 安全上限），没有 `[acp]` 专属配置项；若需可配置，须单开 Task 并校验上限、`budget.tool_timeout_ms` 与工具安全上限的关系。验收仅使用 `/usr/bin/python3` stub fixture，未覆盖真实第三方 MCP server 或 Paseo 手工 MCP 会话；若需兼容性验收，须单开 Task。
- [ ] **[open 2026-12-31]** ACP 权限请求已由 ACP-6（2026-11-16）实现：敏感固定集 `bash`/`write_file`/`delegate_task`，一次性 `allow_once`/`reject_once`，客户端 `cancelled`/固定 5 分钟超时/transport 错误全部 fail-closed，真实 provider `toolCallId`（ACP-6a 的 `Tool::execute_with_call`）。剩余限制：只支持一次性批准（无 allow_always/reject_always、无跨 turn 持久化）；`read_file`、WASM 与 MCP 工具不询问；超时只失败当前工具而不结束 turn；`delegate_task` 子工具不单独询问。若需要持久批准、逐子工具授权或可配置超时，须单开 Task 定义批准存储与撤销语义；不得用空/合成 toolCallId。
- [ ] **[open 2026-12-31]** ACP-7b 已实现 `session/list`/`delete`/`resume`/`close`。delete 只删除 ACP 索引并释放 live session，事件库保持 append-only，不提供物理删除或空间回收。若需要隐私删除/GC，必须单开 Task 设计 tombstone、事件引用与跨会话恢复语义，不得直接修改或删除 append-only 事件行。
- [ ] **[open 2026-12-31]** ACP-7b 的 close/delete 取消 active prompt 后最多等待 5 秒；provider/tool 不响应取消时仍会确认，worker 可能继续运行到自身退出。若需要强制终止/资源回收保证，须单开 Task 定义进程/工具级截止与状态回收。
- [ ] **[open 2026-12-31]** ACP-7b 的 `session/list` 会列出所有有效索引，包括尚无 committed turn 的空会话；Paseo catalog probe 会创建此类索引，Paseo import preview 对 load 失败按“可见但无 preview”处理。若需隐藏空会话，必须先定义“可恢复”过滤与 live 空会话的 list 语义，并单开 Task。
- [ ] **[open 2026-12-31]** ACP-7b 的 load/resume 与 delete/close 之间没有全局请求串行化；`AcpPersistence.mutation` 只串行化 create/record/delete 对索引的写。同一 session id 上并发互斥生命周期请求的最终状态由调度决定；若需线性一致性，须单开 Task 设计 per-session 状态机或锁。
- [ ] **[open 2026-12-31]** ACP-7b 的 `session/list` 是目录扫描快照，不是跨并发写入的原子快照；基于 `(updatedAt, sessionId)` 的 keyset 游标在跨页期间新增/删除时会产生正常漂移。若需要稳定快照，须单开 Task 定义快照标识、生命周期与过期策略。
- [ ] **[open 2026-12-31]** ACP-7a 之前创建的会话没有索引，无法恢复；索引也不兼容未来 schema 变更（当前 version=1，遇到不支持的版本 fail-closed 为 `-32603`）。若需要迁移旧会话，必须单开 Task 定义扫描/匹配规则与隐私边界。
- [ ] **[open 2026-12-31]** ACP-7a 的索引更新是每 session 的读-改-原子写，没有跨进程文件锁；`[acp].state_dir` 只应供一个 ACP 进程使用。若需要多进程共享，须单开 Task 设计锁/冲突策略。
- [ ] **[open 2026-12-31]** ACP-7a 的历史重建只从最新可恢复 turn 开始；若最新事件流损坏，会回退并丢失更晚已提交的 turn。若需要逐 turn 合并恢复所有历史，须单开 Task 处理 turn 边界、重复 user 消息与 tool pair 跨 turn 重组。
- [ ] **[open 2026-12-31]** ACP-7a 的索引追加发生在 prompt update barrier 之后、response 之前，但事件库写入与索引写入不是跨存储事务；崩溃可能造成索引与事件流短暂不一致（load 通过回退/失败处理，不静默返回错误对话）。若需要严格原子性，须单开 Task 设计两阶段提交或从事件库推导索引。
- [ ] **[open 2026-12-31]** Phase 6 的 ACP session `cwd` 必须位于启动 workspace root 内；memory/recorder/skills/wasm 仍按启动 root 作用域，因此不支持一个进程服务多个 workspace。若需 per-session workspace 服务，须单开 Task。
- [ ] **[open 2026-12-31]** Phase 6 的 ACP 模式禁用 acceptance 重试（每 prompt 单次 attempt）；与 REPL/one-shot 的 acceptance 行为不同。启用重试前必须先定义 v1 客户端对 `messageId`/notice 的兼容策略。
- [ ] **[open 2026-12-31]** Phase 6 每个 prompt 都把完整历史写入事件库，存储随对话增长呈 O(n²)；后续可改为增量 + 前序 turn 引用，但不得改变 replay 语义而不单开 Task。
- [ ] **[open 2026-12-31]** Phase 6 ACP 路径必须把 EventPump broadcast `Lagged` 当内部错误处理；现有 CLI 的“只 warn 并继续”行为不得用于 ACP。若要彻底消除 lag，需另开 Task 改同步持久化/背压设计。
- [ ] **[open 2026-12-31]** Phase 6 只支持 ACP stable v1，不支持 v2 alpha；真实客户端互通（至少 initialize → new → 两轮 prompt → cancel）需要人工验收，至少覆盖 Paseo，不能仅凭单元测试或脚本化客户端宣称支持。
- [ ] **[open 2026-12-31]** Phase 6 的 `[acp]` 四项限制在进程启动时读取并冻结；热加载修改 `[acp]` 会整份拒绝（stderr 报 `reload rejected: 'acp'`），必须重启 ACP 进程才能改变 session/prompt/history 上限。若需在线调整限制，须先定义已存在 session 的迁移/裁剪语义，单开 Task。
- [ ] **[open 2026-12-31]** Phase 6 的 ACP ConfigWatcher 随首次 prompt 的惰性 runtime 装配启动（`assemble_runtime` 成功后才 spawn）；进程启动到首次 prompt 之间的配置文件修改不会触发通知，首次 prompt 使用启动快照，之后需再次修改文件才会被观察。若要求从 `initialize` 起就监听，需把 watcher 与 runtime 装配解耦并定义首次 prompt 取哪一份快照，单开 Task。
- [ ] **[open 2026-12-31]** Paseo 0.15.x 的全局 provider catalog 探测会用 `cwd = $HOME` 调用 `session/new`；Jessica 的 cwd 又被限制在 ACP 进程启动 root 内，因此当 Paseo daemon 从项目目录启动且 workspace 在 `$HOME` 之外时，provider 目录刷新会报 `cwd must be inside the startup workspace root`。当前通过从 `$HOME` 启动 daemon（workspace 位于 `$HOME` 下）或 wrapper `cd` 到共同祖先规避，并已记录到 README；若要在任意 daemon cwd 下支持，需要单开 Task 定义可配置的额外允许根或 Paseo 专用 catalog 处理，不能在 ACP-4 放宽 cwd containment。
- [ ] **[open 2026-12-31]** 可执行文件名仍为 `jessica-cli`（需要 `cargo run -p jessica-cli -- acp`，安装后命令名为 `jessica-cli`），而 Phase 6 Task 文案写的是 `jessica acp`。改名（如设置 `[[bin]] name = "jessica"`）会影响现有脚本、文档与发布产物，需单开 Task 统一命名并更新全部调用点，不得在 ACP Task 中顺手改动。
- [ ] **[open 2026-12-31]** Task 8.3 的 `trace digest --all` 与 `trace verify --all` 仍按 `trace_heads` 枚举 turn；`trace_events` 中可能存在但未被任何 head 索引的孤儿行不会进入审计或 digest，其链缺失也不可见。Task 8.4 的 `trace export --all` 复用同一枚举来源，因此也不会导出孤儿行。若要覆盖全库一致性，须单开 Task 定义孤儿行扫描、归属与修复语义（只读审计不得自动修复），并明确迁移/损坏边界；不得在 8.4+ 顺手改变 `--all` 的枚举来源。
- [ ] **[open 2026-12-31]** Task 8.4 的 `trace verify-bundle` 明确拒绝 `--replay`，bundle 本身不携带 provider/工具环境与回放所需的完整外部状态。若要离线重放，须先定义可重放的 bundle 子集、环境声明、结果 schema 与 mismatch 报告，并证明不会执行未受信内容；单开 Task。
- [ ] **[open 2026-12-31]** Task 8.4 的 bundle 不是签名或时间戳凭证；能重写整个 bundle 者可重算逐 turn 与聚合 digest。若需证明“由某方在某时生成”，须单开 Task 引入签名（密钥管理、算法与依赖审批）或 RFC 3161 TSA，不得在现有格式中静默扩展。
- [ ] **[open 2026-12-31]** Task 8.4 只导出正面证据：invalid trace 不能导出，遗漏的 turn 本身不可证伪，`--expect` 只能锚定聚合而不能证明预期 turn 集合完整。若要支持负证据/省略证明，须先定义预期 turn 清单、服务端日志对照或累计 Merkle 根等语义，单开 Task。
- [ ] **[open 2026-12-31]** Task 8.4 的 bundle 含完整 trace payload 与 legacy 行，可能包含提示、模型输出、工具参数和路径等敏感数据；当前没有脱敏、字段裁剪或过期删除机制。隐私删除/保留期须与 append-only 契约一并通过单开 Task 设计，不能静默改写已导出 bundle。
- [ ] **[open 2026-12-31]** Task 8.4 的 export 使用一次性 `std::fs::write`，进程在写入中途崩溃或被强杀时可能留下截断文件（不会留下部分验证通过的 bundle，但需要重新导出）。若要求原子发布，须单开 Task 改为同目录临时文件 + fsync + rename，并定义跨文件系统行为。
- [ ] **[open 2026-12-31]** Task 8.4 未把 bundle 聚合暴露到数据库侧 `trace digest --all`；若需要 CI 直接对在线库输出聚合而不导出文件，须单开 Task 定义命令面与兼容性（不得改变既有 digest 文本/JSON 契约）。
- [ ] **[open 2026-12-31]** Task 8.5 的 v1 replay 只支持单 attempt：version-1 trace 没有逐 attempt 的 bootstrap 字段，多个 attempt 可能从不同会话开始，无法从单个 `turn_started.messages` 重建。若要支持，须先扩展 trace v2 或定义可验证的 attempt 级 bootstrap 记录，不能猜测。
- [ ] **[open 2026-12-31]** Task 8.5 的 resumed replay 只支持单 attempt：trace 只有一个 `turn_started` checkpoint 会话与首轮编号，多个 attempt 可能从不同 checkpoint 或不同预算恢复。若需支持，须单开 Task 定义每 attempt 的 checkpoint、rounds_completed 与预算来源。
- [ ] **[open 2026-12-31]** Task 8.5 的 resumed replay 要求首个事件是 `RoundStarted`；若 resumed 会话在产生任何模型轮之前结束，trace 无法区分 `rounds_completed` 的具体值。若要支持无轮 resumed trace，须在 trace 中显式记录 checkpoint 轮数或恢复边界，不能从缺失信息推断。
- [ ] **[open 2026-12-31]** Task 8.5 的 resumed replay 无法核对原始 `Budget.max_rounds`：trace 未记录该配置。当前以 `rounds_completed + 脚本轮数` 作为总预算，可复现 `Completed`/`Error`，并在 `BudgetExceeded` 时恰好还原消息中的原始总值；但无法证明未耗尽时的原始上限。若需严格核对，须扩展 trace schema 记录预算配置并单独迁移/兼容。
- [ ] **[open 2026-12-31]** Task 8.5 的 `--all --replay` 顺序执行并逐 turn 重新打开只读库；枚举后外部新增的 turn 不会进入本次运行，且大库的逐 turn 建连成本为 O(turns)。若要并发、单连接复用或稳定快照，须单开 Task 定义只读隔离、连接生命周期与错误顺序。
- [ ] **[open 2026-12-31]** Task 8.5 的批量 unsupported 错误只列出受影响的 turn id 与数量，具体原因在每 turn 的 JSON/text `replay.reason` 中；若需错误消息本身携带逐 turn 原因，须定义稳定的多行错误格式并考虑 CLI 机器消费兼容性。
