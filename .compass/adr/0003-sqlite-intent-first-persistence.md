# ADR-0003: 采用内嵌 SQLite（WAL）作为 V1 持久层实现

- **状态**：Accepted
- **日期**：2026-11-26
- **关联规格**：`spec/architecture.md` 第 6 节

## 背景

`felo` 本地桌面端需要持久化会话元数据与事件流，支持会话列表排序、按工作区过滤、重启恢复，以及崩溃后防止重复触发文件写入或 Shell 副作用。

## 决策

1. V1 `SessionStore` 默认实现选用**内嵌 SQLite**（`SqliteSessionStore`，`rusqlite` bundled + WAL 模式），零外部服务依赖。
2. 保持极简双表结构：`sessions`（`Session` 元数据与模型偏好索引）与 `journal_records`（追加式不可变事实账本 `JournalRecord` / `JournalEntry`，按 `(session_id, record_seq)` 严格递增）。
3. 遵循**意图先落盘（Intent-First）**与崩溃恢复不变量：执行写文件或 Shell 前先在事务中提交 `ToolExecutionStarted`；重启发现未闭合意图时补写 `Interrupted(Unknown)` 并关闭未终结 Turn，**禁止自动重放副作用**。

## 备选方案与取舍

| 方案 | 优点 | 缺点 / 否决原因 |
| :--- | :--- | :--- |
| 内嵌 SQLite WAL（选定） | 原生事务原子提交（无半行撕裂尾）、自带会话列表查询与索引、单文件易于备份、跨平台一致 | 二进制存储需通过 CLI/工具查看（可按需加简单导出命令） |
| 单会话 JSONL 文件 | 文本直接可读 | 需自行维护文件排他锁、撕裂尾截断与会话索引扫描 |

## 影响与约束

- **物理共享、逻辑分域**：底层 `SqliteDb` 管理单文件 WAL 连接；业务逻辑仅依赖细粒度领域 Trait（当前为 `SessionStore`），禁止抽象出大而全的万能 `Persistence` Trait。
- **配置分离**：用户设置、模型端点与密钥归 `Config`（本地配置文件 / 环境变量），不写入 SQLite。
- 连续流式正文 delta 仍留在内存不落盘，避免高频写库。
- `felo-core` 需覆盖“意图事务提交后、结果提交前崩溃”的恢复故障注入测试。
