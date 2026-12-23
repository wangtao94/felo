# M0 工作拆解（内核最小闭环 · `v0.1`）

> 当前里程碑的滚动拆解（遵循 [workflow.md](../workflow.md) 原子小步、近细远粗原则；宏观 DoD 见 [roadmap.md](roadmap.md)）。M0 完结后本文件归档或移除，不长期滞留 `spec/`。

- **当前进展**：已完成 `M0.1–M0.7`（协议、内核状态机、并发 Actor、权限裁决与全部 6 个内置工具），下一步推进 **`M0.8`**。
- **范围守卫**：M0 仅用 `InMemorySessionStore`；SQLite、`AnthropicProvider` 与项目指令留 M1，受管后台 Shell 留 M1.5。

## 待推进步骤

| 步骤 | 状态 | 核心概念（1~2 个） | 主要范围 | 验收出口 |
| :--- | :--- | :--- | :--- | :--- |
| **M0.8** | 待规划 | `OpenAiChatProvider` SSE 流式解码与工具参数组装 | `felo-core::provider::openai_chat` | 自定义 `base_url`、半截 JSON 不触发工具、错误映射与 Cancel 断流（本地 mock SSE 单测） |
| **M0.9** | 待规划 | 极薄组合根 + CLI 交互与 M0 DoD 验收 | `felo-cli` | 真实 Rust 项目跑通“定位 → diff 审批 → 修改 → `cargo test` → 汇报”，覆盖 Deny / 乐观锁 / Cancel |

## 已完成归档

| 步骤 | 核心主题 | Commit |
| :--- | :--- | :--- |
| **M0.1** | `felo-protocol` 零重依赖纯数据契约 | `e4cd164` |
| **M0.2** | `felo-core` 5 类薄端口、3 层错误、账本与投影骨架 | `8701c06` |
| **M0.2b** | `TurnPhase` / `TurnOutcome` 分离与 `Event::TurnStarted` | `2c8222a` |
| **M0.3** | `TurnRunner` 状态机直线主干（Happy Path） | `f1aea6b` |
| **M0.3b** | 工具关联加固与 `append_entries` 原子追加 | `273051e` |
| **M0.4** | 两阶段防竞态审批、统一终结与 3 阶段协作取消 | `e04b67f` |
| **M0.5a** | `assistant_draft`、`ToolCallPrepared` 与增量投影 | `13039d2` |
| **M0.5b** | `Harness` Actor 所有权移交、单会话互斥与故障隔离 | `3b5f532` |
| **M0.5c** | 原子水位订阅与 `stream_epoch` 惰性淘汰换代 | `e9ae531` |
| **M0.5d** | `ToolAction` + `PermissionEvaluator` 三态权限裁决 | `fe9e68d` |
| **M0.6a** | 路径规范化与工作区边界 + `hashline` / `read` | `c69e862` |
| **M0.6b** | `.gitignore` 感知只读检索（`glob` / `grep`）与协作取消 | `6379a74` |
| **M0.6c** | `hashline` + SHA-256 乐观锁 + 有界 Diff（`edit` / `write`） | `db7c4c1` |
| **M0.7** | `ShellExecutor` 纯值抽象 + 前景 `shell`（Unix 进程组零 `unsafe` 清理） | `39482fe` |
