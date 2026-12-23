# `.compass/` 资料总索引

`.compass/` 是 `felo` 研发期内部知识空间（存放协作约定、当前规格、ADR 与调研归档，不放源码或临时草稿）。按任务场景按需加载对应文档：

### 协作与规范

| 文档 | 何时读取 |
| :--- | :--- |
| [workflow.md](workflow.md) | 首次进入仓库、规划任务、更新文档或交付验收前 |

### 规格真值（`spec/`）

| 文档 | 何时读取 |
| :--- | :--- |
| [spec/product.md](spec/product.md) | 讨论需求、判断 V1/V2 边界、设计交互与验收场景前 |
| [spec/architecture.md](spec/architecture.md) | 设计模块边界，或修改 Loop、事件契约、工具、持久化与事件桥接前 |
| [spec/roadmap.md](spec/roadmap.md) | 规划阶段任务、切换里程碑或评估 V2 候选功能前 |
| [spec/m0-plan.md](spec/m0-plan.md) | 查看或滚动更新当前 M0 子步拆解与落盘 Commit |

### 架构决策记录（`adr/`）

| 文档 | 何时读取 |
| :--- | :--- |
| [adr/0000-template.md](adr/0000-template.md) | 新增高影响或不可逆架构决策记录时 |
| [adr/0001-static-core-loop.md](adr/0001-static-core-loop.md) | 考虑引入插件框架、动态注册表或调整核心装配方式前 |
| [adr/0002-in-process-events-and-ui-bridge.md](adr/0002-in-process-events-and-ui-bridge.md) | 修改 `Command`/`Event` 契约、事件桥接或评估跨进程协议前 |
| [adr/0003-sqlite-intent-first-persistence.md](adr/0003-sqlite-intent-first-persistence.md) | 修改会话存储表结构、SQLite WAL 事务或崩溃恢复不变量前 |

### 调研与参考（`research/`）

| 文档 | 何时读取 |
| :--- | :--- |
| [research/harness-survey.md](research/harness-survey.md) | **[归档参考]** 仅在需对照外部产品（Zed / Codex / Claude Code / OpenCode / Pi / Goose / dsh）实现事实时查阅，不作为当前规格依据 |
