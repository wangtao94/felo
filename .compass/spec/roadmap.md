# `felo` 开发路线（Roadmap）

本文档定义 `felo` 从最小内核闭环到开源发布版的渐进里程碑。Coding Agent 实施任务时必须严格对齐当前里程碑范围，禁止超前实现后续里程碑功能。

**当前阶段**：**M0 · 内核最小闭环（`v0.1`）**（滚动工作拆解与子步进度见 [m0-plan.md](m0-plan.md)）

## 里程碑总览

| 里程碑 | 阶段目标 | 核心交付范围 | 出口验收标准（DoD） |
| :--- | :--- | :--- | :--- |
| **M0 · 内核最小闭环** (`v0.1`)（[拆解](m0-plan.md)） | 跑通 Harness 骨架与状态机（纯 CLI，零 UI） | Cargo Workspace（`felo-protocol` + `felo-core` + `felo-tools` + `felo-cli`）；Turn 状态机 + 纯可序列化 `Command`/`Event`；6 个核心工具（`read`/`glob`/`grep`/`edit`/`write`/`shell`，采用 `hashline` + 文件级 SHA-256 乐观锁与有界截断）；最简 `Allow / Deny` 审批（+ `YoloApproveGate` 开关）；首个 Provider：**`OpenAI Chat Completions`**（支持自定义 `base_url`）；基础 Cancel 清理 | CLI 在真实 Rust 项目跑通“定位 → diff 预览审批 → 修改 → `cargo test` → 汇报”；Deny、乐观锁冲突与 Cancel 均干净收尾 |
| **M1 · 韧性与双协议验证** (`v0.2`) | 补齐持久化与恢复不变量，验证 5 个薄抽象无泄漏（纯 CLI） | `SqliteSessionStore`（基于 `SqliteDb` WAL、事务原子提交、意图先落盘、`Interrupted(Unknown)` 禁重放）；补齐第 2 个 Provider：**`Anthropic Messages`**（含 `OpaqueBlock` 续传）；加载项目根 `AGENTS.md`（回退 `CLAUDE.md`）；基础 token 统计 | 故障注入单测全绿（执行中崩溃不重放）；两套 Provider 均通过多轮工具调用与中断测试 |
| **M2 · 交互前端闭环** (`v0.3`) | 确定 UI 技术选型并接入 `felo-protocol` / `EventBridge` | `felo-ui`（具体技术栈待选型）单窗口/单屏：工作区/会话切换、消息流（底部跟随 + 上滚锁定）、可折叠工具卡（diff / 截断提示）、内联 `Allow / Deny`、多行输入与停止；带水位快照订阅 + delta 合批刷新 | 选定前端流畅完成 M0/M1 同一端到端任务；高频流式输出不卡顿、不阻塞审批与停止 |
| **M3 · 日常自举可用版** (`v0.5`) | 补齐真实高频痛点，达到“用 `felo` 开发 `felo`”（Dogfooding） | 窄范围会话级授权 + 拒绝附理由（`Deny with reason`）；上下文自动/手动压缩（`Compaction`）；接入 `OpenAI Responses` 适配器；基础快捷键、Markdown 与代码高亮、简洁设置面板 | 用 `felo` 自身完成至少 3 个真实功能/修复任务，长会话触发压缩后稳定可用 |
| **M4 · 开源发布版** (`v1.0`) | 成为可开箱使用、架构清晰可读的开源 Agent Harness | 跨平台 CI 与预编译发行包（Windows / Linux / macOS）；面向用户与学习者的 `README` 与架构导览；配置校验与脱敏诊断日志；按需补齐 1~2 项高价值能力（如多文件 `apply_patch` 或轻量外部协议壳），继续拒绝边角料 | 新用户下载二进制 + 填 API Key 3 分钟内跑通首个任务；CI 全绿，仓库可作为 Rust Agent Harness 参考范本 |

## Provider 推进顺序依据

- **M0 先做 `OpenAI Chat Completions`**：生态覆盖最广（OpenAI / DeepSeek / Kimi / Qwen / OpenRouter / 本地引擎均可用自定义 `base_url` 立即实测），能最快跑通全链路闭环。
- **M1 再补 `Anthropic Messages`**：用结构差异显著的 `content_block_*` 与 `thinking`/`signature` 续传块反向验证 `ModelProvider` + `ProviderOpaque` 抽象边界无协议泄漏。
