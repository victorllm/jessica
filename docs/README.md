# Jessica 文档索引

本目录保存当前架构、路线图、Deferred 待办、版本变更、架构决策记录（ADR）以及历史归档；仓库根目录保留 `README.md` 与 `CLAUDE.md` 作为入口。

## 当前文档（canonical）

| 文档 | 用途 |
| --- | --- |
| [`../README.md`](../README.md) | 使用说明、配置、CLI/ACP 行为与已知限制 |
| [`Arch.md`](Arch.md) | 当前实现架构、运行时数据流、依赖边界与证据模型 |
| [`ROADMAP.md`](ROADMAP.md) | 当前路线图与 backlog |
| [`DEFERRED.md`](DEFERRED.md) | 当前 Deferred 待办与过期标记 |
| [`CHANGELOG.md`](CHANGELOG.md) | 版本变更说明 |
| [`../CLAUDE.md`](../CLAUDE.md) | 跨会话工程约束、依赖规则与冻结策略 |
| [`adr/`](adr/) | 架构决策记录（ADR-0001–ADR-0005） |

## 历史归档

归档文档保留历史设计、计划或评估时点，不再代表当前实现；除修正失效链接外不随新版本更新。

| 文档 | 时点 | 说明 |
| --- | --- | --- |
| [`archive/DESIGN.md`](archive/DESIGN.md) | 2026-11-11（Phase 0–4） | 早期设计目标、核心契约与 Phase 0–4 实现记录 |
| [`archive/PLAN.md`](archive/PLAN.md) | 2026-12-31 归档 | 历史开发计划与任务执行日志；当前路线图见 `ROADMAP.md` |
| [`archive/arch-eval-2026-12-29.md`](archive/arch-eval-2026-12-29.md) | 2026-12-29（v0.20.1） | 软件工程最佳实践视角的架构评估；v0.21.0 已处理主要问题 |

## 文档治理与过期规则

- **Canonical 文档**：`Arch.md`、`ROADMAP.md`、`DEFERRED.md`、`CHANGELOG.md` 与 ADR 是当前事实来源；每次发布前更新版本快照与状态。
- **ADR**：新架构决策写入 `adr/NNNN-<topic>.md`，不修改既有 ADR 的决策内容；需要更正时新增 ADR。
- **Deferred**：条目必须带 `[open|done|superseded|stale YYYY-MM-DD]` 标记；超过 180 天未复核的 `open` 条目视为 `stale`，不得继续静默累积。
- **归档**：过期设计、历史计划或不再维护的说明移入 `archive/`，并在上表登记时点与替代文档；归档文件保持只读语义。
