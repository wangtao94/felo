# `felo` 技术架构（Architecture Spec）

本文档是 `felo` 的技术架构唯一真值，严格对齐 [product.md](product.md) 的 V1 最小闭环与 V2 渐进演进边界。关键选型理由见 `.compass/adr/`。

## 1. Workspace 与 Crate 分层

采用单向依赖的 Cargo Workspace，用独立协议 crate 在编译期物理锁死纯数据契约，确保核心引擎完全不依赖任何 UI 框架，未来可无缝接入任意前端（原生桌面、Web、TUI 或跨进程客户端）：

```text
felo/
├── Cargo.toml
└── crates/
    ├── felo-protocol/ # 零重依赖（仅 serde/serde_json，不引 tokio，#![forbid(unsafe_code)]）：Command / Event / SessionSnapshot / OpaqueBlock
    ├── felo-core/     # 纯中心内核（Rust + Tokio，#![forbid(unsafe_code)]）：Harness / HarnessHandle / TurnRunner、5 个薄 Trait 端口、审批、上下文、SQLite、Provider
    ├── felo-tools/    # 外围工具适配器（依赖倒置实现 felo-core::Tool）：6 个内置工具、路径边界、hashline、乐观锁与跨平台 ShellExecutor
    ├── felo-cli/      # 极薄组合根与终端壳：阶段 1 验收入口，装配内核与工具并通过 HarnessHandle 驱动
    └── felo-ui/       # 后续前端壳（UI 选型待定，M2 引入）：通过 HarnessHandle 或薄协议壳消费快照与 Event 流
```

- **依赖方向（依赖倒置）**：
  - `felo-protocol`：零业务/运行时依赖（物理上杜绝在协议类型中夹带 `oneshot::Sender`、`Arc` 或内部状态；启用 `#![forbid(unsafe_code)]`）。
  - `felo-core → felo-protocol`（纯中心内核，禁止引入任何 UI crate 与具体内置工具实现；启用 `#![forbid(unsafe_code)]`；内部通过 `mod` 与 `pub(crate)` 组织 `harness`、`turn`、`approval`、`context`、`provider`、`tool`、`store`、`snapshot` 模块）。
  - `felo-tools → felo-core, felo-protocol`（外围工具适配器层，反向依赖 `felo-core` 实现 `Tool` Trait，运行时由内核通过 `dyn Tool` 调用；将检索依赖、文件系统副作用与跨平台进程控制 `unsafe` 物理隔离在内核之外）。
  - `felo-cli → felo-core, felo-tools, felo-protocol`；未来 `felo-ui`（或 `felo-server`）仅通过 `felo-protocol` 与 `HarnessHandle` 接入内核，在组合根装配 `felo-tools`。
- **开发与验收环境**：在物理 Linux 桌面环境下统一完成 `felo-protocol` / `felo-core` / `felo-tools` / `felo-cli` 及后续前端的开发、单测与端到端验收。

## 2. 面向渐进演进的 5 个薄抽象边界

核心 Loop 仅面向以下 5 个 Trait 编程，不引入动态插件容器或依赖注入框架（见 [ADR-0001](../adr/0001-static-core-loop.md)）：

| 抽象边界 | 最小职责 | V1 实现 | V2 渐进演进方式 |
| :--- | :--- | :--- | :--- |
| `ModelProvider` | 发起流式请求，输出统一 `ModelEvent`（正文增量、完整工具调用、用量、终止原因）；内部封装协议续传块 `OpaqueBlock` | `OpenAiChatProvider`、`AnthropicProvider` | 新增 `OpenAiResponsesProvider`，Loop 零改动 |
| `Tool` / `ShellExecutor` | 声明 JSON Schema、参数/路径校验、动作意图（`ToolAction`）、预览与有界截断输出；`ShellExecutor` 隔离平台 Shell 与进程树清理 | `felo-tools` 提供 6 个内置工具（`read` / `glob` / `grep` / `edit` / `write` / `shell`，采用 `hashline` + 文件级 SHA-256 乐观锁）+ Unix/Windows `ShellExecutor` | 扩展 `apply_patch`、文件检查点、后台异步 Shell |
| `ApprovalGate` | 接收权限裁决判为 `Ask` 的工具预览请求，异步等待人工审批决定（权限裁决由 `felo-core` 内部 `PermissionEvaluator` 消费 `PermissionInput { tool_name, action, workspace_root }` 输出 `PermissionVerdict::{Allow, Ask, Deny}`，严禁接触原始 JSON `Value`） | `InteractiveApprovalGate`（最简 `Allow / Deny`）+ `YoloApproveGate`（仅处理 `Ask`，不覆盖策略 `Deny`） | M3 按四段一维管线演进（硬安全约束/`plan` → 显式规则与会话窄授权 → 模式默认策略 → `dont_ask` 收敛），`ApprovalGate` 保持纯交互通道 |
| `SessionStore` | 会话元数据管理、事件顺序追加、事务原子落盘与崩溃恢复 | `SqliteSessionStore`（基于共享底层 `SqliteDb` WAL 连接） | 未来新增其他持久域可共用 `SqliteDb` 但各自暴露独立小 Trait；配置类数据归 `Config` 文件不入库 |
| `ContextBuilder` | 组装发给模型的输入（系统提示、项目根 `AGENTS.md`/`CLAUDE.md`、历史与本轮工具结果） | `FullHistoryContextBuilder`（+ 基础 token 统计） | 内部加入 `Compaction` 摘要与截断边界 |

## 3. 核心 Loop 状态机与事件契约

### 3.1 运行时分工、所有权移交与 Turn 状态机

- **`Harness`（内部字段私有，启动即移交）**：多会话总运行时，持有 `SessionStore`、`ModelProvider`、`Tool` 注册表等资源。通过 **`Harness::builder()...spawn(rt) -> HarnessHandle`** 将自身所有权 `move` 进后台 Tokio 任务，外界永久无法直接访问或绕过它修改状态。
- **组合根与渐进式 DI**：仅在宿主入口（M0–M1 为 `main.rs` 显式 Builder 构造注入，M2–M3 演进为读取 `config.toml` 的独立 `bootstrap` 模块）装配 5 个 Trait 实现并调用 `spawn()`；不引入运行时反射 DI 容器。
- **`HarnessHandle`**：对外暴露的轻量 `Clone + Send + Sync` 控制句柄，是 CLI、未来 UI 前端（进程内直连或通过 `felo-server` 跨进程桥接）访问内核的唯一入口，提供会话管理（`create_session` / `list_sessions`）、命令受理（`send(Command)`）、带水位订阅（`subscribe(session_id)`）与优雅关闭（`shutdown`）。
- **`TurnRunner`（内核私有 `pub(crate)`）**：负责单次 Turn 的状态机推进，不直接暴露给宿主；每个 Session 同时仅允许 **1 个活动 Turn**（由 `Harness` Actor 独占槽位统一保证互斥与任务监督），V1 串行执行工具调用：

```text
[Session 空闲: active_turn = None]
  └─(收到 Submit)──→ TurnStarted ──→ ActiveTurn { id, phase: Preparing }

ActiveTurn 阶段（TurnPhase）:
Preparing → Streaming ──(无工具调用且正常结束)──→ TurnFinished(Completed) ──→ [Session 空闲]
                │
           (组装出完整工具调用)
                ↓
       参数校验 & PermissionEvaluator::evaluate(&PermissionInput)
        ├─(Allow)────────→ RunningTool ──(落盘结果)──→ Preparing
        ├─(Ask)──────────→ AwaitingApproval (ApprovalGate)
        │                   ├─(Allow)──→ RunningTool
        │                   └─(Deny)───→ 落盘拒绝结果 ──→ Preparing
        └─(Deny)─────────→ 落盘拒绝结果（无审批事件）──→ Preparing

任意活动阶段 ──(收到 Cancel)──→ Cancelling ──(清理流/审批/子进程)──→ TurnFinished(Cancelled) ──→ [Session 空闲]
任意活动阶段 ──(不可恢复错误)─→ 清理并落盘 ───────────────────────→ TurnFinished(Failed)    ──→ [Session 空闲]
```

- **对象归属分离**：会话是否空闲由 `SessionSnapshot.active_turn: Option<ActiveTurn>` 表达（同时保留 `last_turn: Option<FinishedTurn>`、独立平铺的 `pending_approval: Option<ApprovalRequest>` 与当前模型步未提交正文草稿 `assistant_draft: Option<AssistantDraft>`）；活动中的 `TurnPhase`（5 个运行阶段）与已终结的 `TurnOutcome`（`Completed / Cancelled / Failed`）严格分离，已提交历史（`items`）与未提交草稿（`assistant_draft`）严格分离（回合取消/失败时仅丢弃草稿，不误删前序已提交正文），编译期禁止非法组合。

- 模型流解码器必须组装出**完整的工具调用与合法 JSON 参数**后才触发校验与审批，半截分片不得触发执行。
- 模型步仅在 `EndTurn` 无工具或 `ToolUse` 有工具时提交。工具批次内 Provider 调用 ID 必须非空且唯一。截断、异常终止原因与调用 ID 校验失败均终结当前回合，舍弃本步暂存的正文与提案。
- 工具提案、准备、审批与执行记录通过 `ItemId` 关联。Provider 的 `ToolCallId` 用于模型请求与结果的协议配对，可跨模型步复用。账本中的审批请求仅记录审批标识及所属回合、工具项标识，完整 `ApprovalRequest` 由提案、准备与审批请求事实重建。上下文投影校验提案与结果一一配对，快照投影校验审批/执行前的前置事实完整性，均将不完整或重复记录报告为账本错误。
- 若单次模型响应包含多个工具调用且中途发生 Cancel/Failed，后端必须为已纳入历史的调用补齐合法终结结果或舍弃未提交的半截响应，确保下次请求无断裂配对。协议层区分三类非正常工具中断结果：执行前取消（`CancelledBeforeExecution`）、执行中主动协作取消（`CancelledDuringExecution`，不得粗暴 drop 执行中 Future）与崩溃恢复后的结果未知（`InterruptedUnknown`）。
- 交互审批采用两阶段防竞态顺序：先以全局唯一 `ApprovalId` 向 `ApprovalGate` 注册等待者，再落盘并发出 `Event::ApprovalRequested`，最后异步等待决定或取消（退出时自动注销等待者）。策略直接拒绝（`PermissionVerdict::Deny`）不创建 `ApprovalId`、不触发 `ApprovalGate`，与 `ToolCallPrepared` 同批落盘 `ToolExecutionFinished(Denied)` 并发布 `ToolCallUpdated` 终态事件；`YoloApproveGate` 仅处理 `Ask`，不得绕过策略 `Deny`。

### 3.2 纯数据强类型 `protocol::Command` / `Event`（见 [ADR-0002](../adr/0002-in-process-events-and-ui-bridge.md)）

- **UI → Core（`protocol::Command`）**：`Submit { command_id, session_id, text }`、`Cancel { command_id, session_id, turn_id }`、`ResolveApproval { command_id, approval_id, decision }`、`OpenSession { command_id, session_id }`。`HarnessHandle::send(Command)` 返回命令受理结果（如 `SessionBusy` / `SessionNotFound` / `HarnessClosed`），不等待 Turn 执行完成；运行期故障通过 `ErrorRaised` + `TurnFinished(Failed)` 异步通知；过期/重复的 `Cancel` 与迟到/重复的 `ResolveApproval` 幂等丢弃并返回 `Ok(())`。
- **Core → UI（`protocol::Event`）**：携带 `session_id`、`turn_id`、必要的 `item_id`、`stream_epoch` 和单调递增 `event_seq`，区分 `TurnStarted`、`TurnPhaseChanged`、`TextDelta`、`AssistantMessageCommitted`、`ToolCallUpdated`、`ApprovalRequested`、`UsageUpdated`、`ErrorRaised`、`TurnFinished`。
- **带水位快照订阅与代次语义**：`Harness` Actor 为已挂载会话在内存中增量维护投影（含实时 `TurnPhase` 与 `assistant_draft`），在单点串行循环内统一完成事件定序与原子 `(SessionSnapshot, EventReceiver)` 订阅构建（无需暂停 `TurnRunner`）。消费端先取附带 `last_event_seq` 与 `stream_epoch` 的权威快照，随后只应用同 `stream_epoch` 且 `event_seq > last_event_seq` 的增量事件；旧 `turn_id` / 旧 `stream_epoch` 事件直接丢弃。`stream_epoch` 表达会话级事件流连续代次，仅在会话运行时首次挂载或卸载/故障销毁后重建时递增（重复 `OpenSession`、新增订阅或启动新 Turn 均不换代）。空闲（无活动 Turn）且无活跃订阅者（`receiver_count() == 0`）的会话运行时按惰性上限淘汰以保证内存有界，下次访问时从 `SessionStore` 重建投影并分配新 `stream_epoch`。
- **纯可序列化契约纪律（面向未来跨进程 / TS 前端扩展）**：`Command`、`Event` 与 `SessionSnapshot` 必须仅包含 JSON 友好的纯数据并派生 `Serialize + Deserialize`，禁止夹带回调闭包、`Arc`、文件句柄或 `oneshot::Sender`（审批回复一律通过 `approval_id` 关联 `Command::ResolveApproval`；内核 Actor 内部私有请求信封可使用 `oneshot`，但绝不泄漏进 `felo-protocol`）。任何宿主仅通过 `HarnessHandle` 与内核交互（会话管理采用显式请求-响应方法，Turn 执行与交互控制采用纯数据 `Command`，视图同步采用带水位快照与增量事件流）。

## 4. 前后端事件桥接（`EventBridge`）与背压（UI 技术栈无关）

无论未来前端选择 Rust 原生 UI（进程内直连 `HarnessHandle`）、Tauri/Web（通过薄 HTTP/WS/IPC 壳转发 `felo-protocol` JSON）还是 TUI，均遵循同一套桥接约束：

- **所有权隔离**：`Harness`（`felo-core`）独占全部业务状态，全部网络流、文件 I/O、子进程与落盘均在 Tokio runtime 执行；任何前端仅通过 `EventBridge` 订阅事件并维护只读视图投影 `SessionView`。
- **双优先级与合批刷新**：
  - 密集 `TextDelta` 在 `EventBridge` 内按 `item_id` 合并后批量提交给前端主线程/视图层刷新，避免逐 token 触发重绘。
  - `ApprovalRequested`、`TurnFinished`、`Cancel` 走高优先级控制路径，不因正文渲染队列积压而阻塞。
  - 订阅端严重落后时直接断开重同步，从权威 `SessionSnapshot` 重建视图。
- **生命周期解耦**：关闭窗口或切换会话仅结束 `EventBridge` 订阅；显式停止或应用退出由 `Harness` 统一取消 `CancellationToken` 并等待子进程回收完毕。

## 5. 最小工具、乐观锁与跨平台进程清理

| 机制 | 架构约束 |
| :--- | :--- |
| **内置工具与权限映射** | `felo-tools` 提供 6 个内置工具（去 `_file` 后缀）：只读 `read` / `glob` / `grep`（`ToolAction::Read`）、写入 `edit` / `write`（`ToolAction::Modify` / `ToolAction::Create`）、命令 `shell`（`ToolAction::Shell`）。 |
| **路径规范化与工作区权限边界** | 所有文件工具在后端将路径规范化为真实绝对路径（消解 `..` 与 symlink）写入 `ToolAction`（`ToolPreview.file_path` 在工作区内显示相对路径，工作区外一律显示完整绝对路径）；工作区内外权限分流统一由内核 `PermissionEvaluator` 基于 `workspace_root` 裁决（工作区内 `Read` 自动 `Allow`，工作区外 `Read` 及所有 `Create` / `Modify` / `Shell` 均进入 `Ask` 审批，后续 M3 在同一入口叠加用户落盘规则）。 |
| **编辑范式（`hashline`）** | `read` 输出带行号与短内容哈希（`grep` 命中行可顺带附哈希）；`edit` 基于行哈希锚定原子应用单次多处修改/插入/删除（避免行号漂移）；`write` 仅负责排他新建（`create_new`，禁止覆盖已有文件），**不与 `str_replace` 并存**。 |
| **双层防过期（TOCTOU）** | `hashline` 锚点防止“读 → `prepare`”期间的内容漂移；文件级 SHA-256 乐观锁防止“`prepare` 审批 → `execute` 落盘”期间的外部篡改（新建文件采用 `create_new` 排他语义），若期间变化则拒绝覆盖并返回工具错误给模型重读；UI Diff 由后端基于 `before / after` 独立生成。 |
| **检索同源依赖与安全边界** | `glob` 复用 `ignore` + `globset`（对齐 `fd` 遍历、`.gitignore` 与 glob 语义）；`grep` 复用 `ignore` + `globset` + `grep-searcher` + `grep-regex`（对齐 `rg` 正则、过滤与二进制跳过语义）；对齐高频参数语义但**严禁透传任意 CLI flags**（避免击穿只读安全边界）。 |
| **有界输出截断** | `read` 按行分页；`glob` / `grep` 限制命中数与超时；`shell` 并发 drain stdout/stderr，按字节预算保留头尾并附带显式截断元信息供 UI 卡片展示。 |
| **跨平台 Shell 与清理** | V1 保持一次性非交互 `shell`（后台异步 Shell 留待 V2），统一通过 `ShellExecutor` 隔离：Unix 使用 `sh -c` 并设独立进程组，取消/超时向进程组发信号（SIGTERM → 宽限 → SIGKILL）；Windows 使用 `pwsh`/`cmd` 并绑定 Job Object（配合 `kill_on_drop` 兜底），确保子孙进程不泄漏。 |

## 6. SQLite 持久化与配置边界（见 [ADR-0003](../adr/0003-sqlite-intent-first-persistence.md)）

- **配置与事务数据分离**：用户设置、端点与偏好属于 **`Config`**（本地配置文件 / 环境变量，不入库）；会话与事件流由底层共享的 **`SqliteDb`**（`rusqlite` bundled + WAL 模式）承载，对外暴露细粒度的领域接口 **`SessionStore`**（未来若有新持久域可共用同一 `SqliteDb` 文件，各自实现独立小 Trait）。
- **极简表结构（表名与映射结构体严格对齐）**：
  - `sessions(id, workspace_path, provider, model, created_at, updated_at)` ↔ `Session`：会话元数据与当前 Provider/模型偏好（允许未来切换模型）。
  - `journal_records(session_id, record_seq, schema_version, entry_type, payload_json, created_at)` ↔ `JournalRecord`：以 `(session_id, record_seq)` 唯一递增存储全部确定事实（`JournalEntry`：消息、完整工具调用、工具预览、审批请求、审批决定、执行意图、有界结果、回合终态），作为持久事实唯一来源（`ModelRequest` 由此投影计算；`SessionSnapshot` 由账本事实投影并叠加运行时实时阶段如 `Streaming` / `Cancelling` 共同构成）。连续流式 delta 留在内存，不落盘。
- **原子追加与意图先落盘（Intent-First）**：同一同步跃迁的事实使用 `SessionStore::append_entries` 原子追加，分配连续序号，提交后才发布对应事件。正文与完成终态或整批工具提案、审批决定与拒绝结果或执行意图、错误与失败终态各自同批提交。`TurnStarted` 与用量独立提交。工具预览仅由 `ToolCallPrepared` 持久化，每个工具调用至多记录一次，与该调用首次提交的审批请求、执行意图或提前终结结果同批原子追加，不单独提交；审批请求事务与后续审批决定事务分离。任何工具执行前须提交执行意图，实际执行结束后独立提交结果。
- **恢复不变量**：
  1. 依托 SQLite WAL 事务原子性，天然避免半行撕裂尾；启动加载校验 `schema_version` 与 `record_seq` 连续性。
  2. 扫描到存在 `ToolExecutionStarted` 但缺少 `ToolExecutionFinished` 的调用，自动补写 `Interrupted(Unknown)` 配对结果并关闭未终结 Turn，**严禁自动重放副作用**。
  3. 仅处于待审批且无执行意图的调用，恢复时结算为 `CancelledBeforeExecution`。

## 7. Provider 协议适配器隔离

- **V1 首批实现**：`OpenAiChatProvider`（`/v1/chat/completions`）与 `AnthropicProvider`（`/v1/messages`），先打通其一跑通完整闭环，再补第二个验证 `ModelProvider` 抽象无泄漏。
- **不透明续传块（`OpaqueBlock`）**：适配器可随 assistant 消息附带带版本号的私有续传数据（如 Anthropic 的 `thinking` 块与 `signature` / `redacted_thinking`，以及未来 Responses API 的 `reasoning` item），由 `SessionStore` 原样存取、`ContextBuilder` 按当前 `provider` 过滤后原样回传（忽略其他 Provider 的续传块），`TurnRunner` 与 UI 不解析其内部结构。
- **严格配对与错误分类**：区分可回传模型的 `ToolError`、终止当前回合的 `ProviderError`（网络/鉴权/断流）与 `Cancelled`，避免跨层混用异常语义。
