# Jessica 路线图

> 状态：2026-12-31，对应 workspace `0.21.0`。本文档是当前路线图与 backlog；历史计划见 `archive/PLAN.md`，待办与已知限制见 `DEFERRED.md`。

## 当前状态

- `v0.21.0` 已发布，ADR-0001–ADR-0005 已落地：
  - 控制面/观察面分离与生产者侧 journal；
  - 持久化批处理、双预算背压与 ACP 有界输出；
  - 事件契约解耦、trace schema v5 与分级冻结；
  - CLI 领域能力库化（16 个 workspace 成员）；
  - 自动依赖边界检查、日志/指标、依赖审计与 OS 命令隔离。
- 当前架构以 `Arch.md` 为准，决策以 `adr/` 为准，版本变更以 `CHANGELOG.md` 为准。

## 下一版本候选（v0.22.0 方向）

按里程碑目标选择优先级，不在同一版本无差别铺开：

1. **多会话/多工作区 daemon 化**（Paseo 生产化优先）
   - per-session workspace 与资源 scoping；
   - ACP 索引跨进程锁或单写者 lease、稳定 `session/list` 快照；
   - 工具并发（`parallel_safe`）与并发预算账户；
   - cgroup/seccomp 命令隔离补齐。

2. **证据可信边界补齐**（审计/合规优先）
   - RFC 3161 时间戳（G4）与 omission proof；
   - provider wire log 与完整治理 replay；
   - 全存储隐私删除与 artifact 加密策略。

3. **能力与协议扩展**（功能覆盖优先）
   - Anthropic prompt caching/thinking/image；
   - HTTP/SSE MCP、ACP v2 兼容评估；
   - Web Search、glob/regex 等工具面扩展。

## 执行约定

- 新能力先写 ADR 或任务单，不直接在历史 PLAN 中追加。
- 完成后更新本文件的当前状态；发现的新问题写入 `DEFERRED.md` 并标记状态与日期。
