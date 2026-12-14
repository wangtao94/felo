# `.compass/` 资料总索引

## 目录简介与边界

`.compass/` 是 **`felo` 项目研发期的内部导航与知识空间**，专门服务于人与 Coding Agent 的协作开发（与未来对外文档及 `felo` 运行时数据隔离）。

- **放什么**：协作流程（`workflow.md`）、当前有效规格（`spec/`）、架构决策记录（`adr/`）、外部调研与技术证据（`research/`）。
- **不放什么**：源代码、构建产物、临时草稿、一次性调试日志或已废弃的中间方案。

## 按需加载路由表

> 原则：按任务场景精准读取对应文档；当前采用一级总路由，当某个子目录文档超过 10 篇时，再仅对该子目录拆出二级 `INDEX.md`。

### 协作与规范

| 文档 | 类型 | 何时必须读取（触发条件） | 状态 |
| :--- | :--- | :--- | :--- |
| [workflow.md](workflow.md) | 协作流程 | 首次进入仓库、规划阶段任务、更新文档或交付验收前 | 生效 |

### 规格真值（`spec/`）

| 文档 | 类型 | 何时必须读取（触发条件） | 状态 |
| :--- | :--- | :--- | :--- |
| [spec/product.md](spec/product.md) | 产品真值 | 讨论需求、判断功能是否属于 V1 闭环、设计 UI 交互与验收场景前（配套可视化视图：`spec/product.html`，仅人类浏览） | 生效 |
| [spec/architecture.md](spec/architecture.md) | 架构真值 | 设计 Crate/模块边界、修改 Agent Loop、事件契约、持久化或前端事件桥接前（配套架构图谱：`spec/architecture.html`，仅人类浏览） | 生效 |
| [spec/roadmap.md](spec/roadmap.md) | 路线真值 | 规划阶段任务、切换里程碑或判断某功能应归属哪个版本前 | 生效 |
| [spec/m0-plan.md](spec/m0-plan.md) | 当前里程碑拆解 | 查看或滚动更新当前 M0 子步拆解、进度与落盘 Commit（高频更新） | 生效 |

### 架构决策记录（`adr/`）

| 文档 | 类型 | 何时必须读取（触发条件） | 状态 |
| :--- | :--- | :--- | :--- |
| [adr/0000-template.md](adr/0000-template.md) | ADR 模板 | 需要新增一条不可逆或高影响架构决策记录时 | 生效 |
| [adr/0001-static-core-loop.md](adr/0001-static-core-loop.md) | ADR | 考虑引入插件框架、动态注册表或调整核心装配方式前 | Accepted |
| [adr/0002-in-process-events-and-ui-bridge.md](adr/0002-in-process-events-and-ui-bridge.md) | ADR | 修改 `Command`/`Event` 契约、前端事件桥接或评估跨进程协议前 | Accepted |
| [adr/0003-sqlite-intent-first-persistence.md](adr/0003-sqlite-intent-first-persistence.md) | ADR | 修改会话存储表结构、SQLite WAL 事务或崩溃恢复不变量前 | Accepted |

### 调研与参考（`research/`）

| 文档 | 类型 | 何时必须读取（触发条件） | 状态 |
| :--- | :--- | :--- | :--- |
| [research/harness-survey.md](research/harness-survey.md) | 外部调研 | 做产品定义、技术架构选型，或需要对照 Zed / Codex / Claude Code / OpenCode / Pi / Goose / dsh 做权衡时 | 生效 |
