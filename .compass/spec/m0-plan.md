# M0 工作拆解（内核最小闭环 · `v0.1`）

> 本文档为**当前里程碑的高频滚动拆解**，随子步推进持续更新；宏观里程碑与出口验收标准（DoD）以 [roadmap.md](roadmap.md) 为准。
> 遵循 [workflow.md](../workflow.md) 的**原子小步、近细远粗**原则：仅对下一步做详细细化，后续步骤保持粗粒度并按实际消化情况动态调整。

- **当前进展**：`M0.6` 全部文件工具（`M0.6a` `read`、`M0.6b` `glob`/`grep`、`M0.6c` `diff`/`edit`/`write`）已实现并通过评审验收，待推进 `M0.7`（`ShellExecutor` 与 `shell` 工具）。
- **范围守卫**：M0 使用内存 `InMemorySessionStore`；SQLite 持久化、`AnthropicProvider` 与 `AGENTS.md` 加载留待 M1。

## 子步拆解地图

| 步骤 | 状态 | 阶段定位 | 核心概念（1~2 个） | 主要范围 | 验收出口 | 落盘 Commit |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **M0.1** | 已完成 | 静态契约 | 零重依赖纯数据协议 | `felo-protocol`（`Command` / `Event` / `SessionSnapshot` / IDs） | 协议往返 `roundtrip` 单测全绿 | `e4cd164` |
| **M0.2** | 已完成 | 静态契约 | 5 个薄 Trait + 3 层错误 + 账本与投影骨架 | `felo-core`: `error` / `provider` / `tool` / `approval` / `store` / `snapshot` / `context` | `Arc<dyn Trait>` 边界、`InMemorySessionStore`、快照与上下文投影单测全绿 | `8701c06` |
| **M0.2b** | 已完成 | 契约精炼 | `TurnPhase` / `TurnOutcome` / `ActiveTurn` / `FinishedTurn` 分离 + `Event::TurnStarted` | `felo-protocol` + `felo-core::{store, snapshot}` | 消除 `Idle` 混用与非法终态，协议往返与账本投影单测全绿 | `2c8222a` |
| **M0.3** | 已完成 | 直线主干 | `TurnRunner` 状态机（Happy Path） | `felo-core::turn` | Fake Provider/Tool 跑通单轮/多轮工具调用、工具失败自愈、模型失败转 `Failed` | `f1aea6b` |
| **M0.3b** | 已完成 | 契约加固 | 工具关联与账本原子追加 | `felo-protocol` + `felo-core` | 覆盖跨步调用 ID 复用、模型终止原因校验、同步跃迁批次与异常账本拒收 | `273051e` |
| **M0.4** | 已完成 | 叠加韧性 | 两阶段交互审批防竞态 + 统一终结路径 + 3 阶段协作取消 | `felo-protocol` + `felo-core::{approval, error, tool, turn}` | 覆盖 `InteractiveApprovalGate` 防竞态与 `Deny { reason }` 透传、统一 `Completed/Cancelled/Failed` 收口、3 阶段（流/准备审批/执行中）协作取消与多工具原子补齐配对 | `e04b67f` |
| **M0.5a** | 已完成 | 并发外壳（契约与增量投影） | `assistant_draft` + `AssistantMessageCommitted` + `ToolCallPrepared` 正交账本 + 单步增量投影 | `felo-protocol` + `felo-core::{error, store, snapshot, turn}` | 协议往返全绿、`CoreError::{SessionBusy, HarnessClosed}` 就绪、`ToolCallPrepared` 唯一落盘与审批重建、`TurnRunner` 按步发 `AssistantMessageCommitted`、增量与全量投影严格等价 | `13039d2` |
| **M0.5b** | 已完成 | 并发外壳（Actor 与任务监督） | `Harness` Actor 所有权移交 + 单会话互斥与命令受理 | `felo-core::harness`（`HarnessBuilder` / `Harness` / `HarnessHandle`）+ `TurnRunner` 收敛为 `pub(crate)` | `create_session`/`list_sessions`/`send`/`shutdown`、同会话互斥与多会话并发、过期 `Cancel`/迟到 `ResolveApproval` 幂等丢弃、Turn 异常/panic 故障隔离（原 `turn_*` 白盒单测迁入 crate 内部模块） | `3b5f532` |
| **M0.5c** | 已完成 | 并发外壳（带水位订阅与换代） | 内存投影原子订阅 + `stream_epoch` 惰性淘汰换代 | `felo-core::harness` + `felo-core/tests/` | 中途订阅草稿拼接与取消丢弃、并发订阅不漏不重、慢消费者 `Lagged` 重同步、空闲无订阅者上限淘汰、故障换代与旧 epoch 丢弃 | `e9ae531` |
| **M0.5d** | 已完成 | 契约精炼（权限边界） | `ToolAction` 动作声明 + `PermissionInput` / `PermissionEvaluator` / `PermissionVerdict` 三态裁决（`Allow / Ask / Deny`） | `felo-core::{tool, approval, turn, lib}` + 单测（不改 `felo-protocol`） | 移除 `needs_approval: bool`；只读直行、`Ask` 走 Gate、策略 `Deny` 不触 Gate 且预览与拒绝同批落盘、`YoloApproveGate` 不绕过策略 `Deny`、`ApprovalDecision` 穷尽匹配、全量/增量投影一致 | `fe9e68d` |
| **M0.6a** | 已完成 | 真实工具（基础与读取） | 路径规范化与内核工作区权限裁决 + `hashline` 与 `read` 分页截断 | `felo-core::{approval, error}` + `felo-tools::{path, hashline, read}` | 工作区内 `Read` 直放、工作区外 `Read` 及所有写操作进 `Ask`（防 `..`/symlink 绕过，移除死变体 `PathOutOfBounds`）；`hashline` 3 位 hex 编码与解析；`read` 分页/字节截断/二进制拒读/协作取消单测全绿 | `c69e862` |
| **M0.6b** | 已完成 | 真实工具（只读检索） | ripgrep 同源安全检索（`glob` / `grep`）+ 阻塞线程协作取消 | `felo-tools::{search, glob, grep}`（复用 `ignore`/`globset`/`grep-*`） | `.gitignore` 过滤、不跟随 symlink、`.git` 硬排除、有界命中/字节预算截断、`grep` 命中行附 `hashline`、取消与超时即时早停单测全绿 | `6379a74` |
| **M0.6c** | 已完成 | 真实工具（原子写入） | 双层防过期（`hashline` + SHA-256 乐观锁）+ 有界 Diff 预览（`edit` / `write`） | `felo-tools::{diff, edit, write, path, lib}` | 4 原语多处原子编辑/重叠拒收、审批后外部修改触发乐观锁报错、`write` 排他新建与祖先防替换校验、同目录临时文件原子落盘与有界 Unified Diff 单测全绿 | — |
| **M0.7** | 待规划 | 真实工具 | `ShellExecutor` 抽象 + `shell` 工具（Unix 进程组清理） | `felo-tools::shell` | 并发 drain stdout/stderr、头尾截断元信息、Cancel/超时向进程组发 `SIGTERM→SIGKILL` 无孤儿进程 | — |
| **M0.8** | 待规划 | 真实 Provider | `OpenAiChatProvider` SSE 流式解码与工具参数组装 | `felo-core::provider::openai_chat` | 自定义 `base_url`、半截 JSON 不触发工具、错误映射与 Cancel 断流（本地 mock SSE 单测） | — |
| **M0.9** | 待规划 | 端到端闭环 | 极薄组合根 + CLI 交互与 M0 DoD 验收 | `felo-cli` | 在真实 Rust 项目跑通“定位 → diff 审批 → 修改 → `cargo test` → 汇报”，覆盖 Deny/乐观锁/Cancel | — |
