# M0 工作拆解（内核最小闭环 · `v0.1`）

> 本文档为**当前里程碑的高频滚动拆解**，随子步推进持续更新；宏观里程碑与出口验收标准（DoD）以 [roadmap.md](roadmap.md) 为准。
> 遵循 [workflow.md](../workflow.md) 的**原子小步、近细远粗**原则：仅对下一步做详细细化，后续步骤保持粗粒度并按实际消化情况动态调整。

- **当前进展**：`M0.4`（交互审批 + 3 阶段协作取消）已实现并通过验收，待检视。
- **范围守卫**：M0 使用内存 `InMemorySessionStore`；SQLite 持久化、`AnthropicProvider` 与 `AGENTS.md` 加载留待 M1。

## 子步拆解地图

| 步骤 | 状态 | 阶段定位 | 核心概念（1~2 个） | 主要范围 | 验收出口 | 落盘 Commit |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **M0.1** | 已完成 | 静态契约 | 零重依赖纯数据协议 | `felo-protocol`（`Command` / `Event` / `SessionSnapshot` / IDs） | 协议往返 `roundtrip` 单测全绿 | `e4cd164` |
| **M0.2** | 已完成 | 静态契约 | 5 个薄 Trait + 3 层错误 + 账本与投影骨架 | `felo-core`: `error` / `provider` / `tool` / `approval` / `store` / `snapshot` / `context` | `Arc<dyn Trait>` 边界、`InMemorySessionStore`、快照与上下文投影单测全绿 | `8701c06` |
| **M0.2b** | 已完成 | 契约精炼 | `TurnPhase` / `TurnOutcome` / `ActiveTurn` / `FinishedTurn` 分离 + `Event::TurnStarted` | `felo-protocol` + `felo-core::{store, snapshot}` | 消除 `Idle` 混用与非法终态，协议往返与账本投影单测全绿 | `2c8222a` |
| **M0.3** | 已完成 | 直线主干 | `TurnRunner` 状态机（Happy Path） | `felo-core::turn` | Fake Provider/Tool 跑通单轮/多轮工具调用、工具失败自愈、模型失败转 `Failed` | `f1aea6b` |
| **M0.3b** | 已完成 | 契约加固 | 工具关联与账本原子追加 | `felo-protocol` + `felo-core` | 覆盖跨步调用 ID 复用、模型终止原因校验、同步跃迁批次与异常账本拒收 | `273051e` |
| **M0.4** | 已完成 | 叠加韧性 | 两阶段交互审批防竞态 + 统一终结路径 + 3 阶段协作取消 | `felo-protocol` + `felo-core::{approval, error, tool, turn}` | 覆盖 `InteractiveApprovalGate` 防竞态与 `Deny { reason }` 透传、统一 `Completed/Cancelled/Failed` 收口、3 阶段（流/准备审批/执行中）协作取消与多工具原子补齐配对 | — |
| **M0.5** | 待规划 | 并发外壳 | `Harness` Actor 所有权移交 + 带水位快照订阅 | `felo-core::harness`（`Harness` / `HarnessHandle`） | 单会话并发互斥、`ResolveApproval` 路由、`last_event_seq` 去重与旧 epoch 丢弃 | — |
| **M0.6** | 待规划 | 真实工具 | 路径边界校验 + 5 个文件工具 + sha256 乐观锁 | `felo-core::tools`（只读 3 个 + 写入 2 个；届时可按体量拆 `6a/6b`） | 路径越界拦截、有界截断、diff 预览与审批后外部修改触发乐观锁报错 | — |
| **M0.7** | 待规划 | 真实工具 | `ShellExecutor` 抽象 + Unix 进程组清理 | `felo-core::tools::shell` | 并发 drain stdout/stderr、头尾截断元信息、Cancel/超时向进程组发 `SIGTERM→SIGKILL` 无孤儿进程 | — |
| **M0.8** | 待规划 | 真实 Provider | `OpenAiChatProvider` SSE 流式解码与工具参数组装 | `felo-core::provider::openai_chat` | 自定义 `base_url`、半截 JSON 不触发工具、错误映射与 Cancel 断流（本地 mock SSE 单测） | — |
| **M0.9** | 待规划 | 端到端闭环 | 极薄组合根 + CLI 交互与 M0 DoD 验收 | `felo-cli` | 在真实 Rust 项目跑通“定位 → diff 审批 → 修改 → `cargo test` → 汇报”，覆盖 Deny/乐观锁/Cancel | — |
