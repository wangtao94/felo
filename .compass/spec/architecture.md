# `felo` 技术架构（Architecture Spec）

本文档是 `felo` 的技术架构唯一真值，对齐 [product.md](product.md) 与 [roadmap.md](roadmap.md)；关键选型取舍见 `.compass/adr/`。

## 1. Workspace 与 Crate 分层

采用单向依赖的 Cargo Workspace，后端全部 crate 启用 `#![forbid(unsafe_code)]`：

```text
felo/
├── Cargo.toml
└── crates/
    ├── felo/           # 对外极薄门面库（re-export protocol / core / 可选 tools & providers feature），供外部 Rust 项目一行嵌入
    ├── felo-protocol/  # 纯数据契约（仅 serde/serde_json）：Command / Event / SessionSnapshot / OpaqueBlock
    ├── felo-core/      # 中心内核（Rust + Tokio，无网络客户端依赖）：Harness / HarnessBuilder / HarnessActor(private) / TurnRunner(pub(crate))、边界、审批、上下文、ModelProviderRouter、SQLite [M1]
    ├── felo-providers/ # 外围模型协议适配器（反向依赖 felo-core 实现 ModelProvider）：HTTP/SSE 传输与 OpenAiChatProvider / AnthropicProvider [M1]
    ├── felo-tools/     # 外围工具适配器（反向依赖 felo-core 实现 Tool）：6 个内置工具、路径边界、hashline、乐观锁与 ShellExecutor
    ├── felo-cli/       # 极薄组合根与终端验收入口（经 felo 门面接入，二进制产物名为 felo）
    └── felo-app/       # [M3] 前端壳（UI 待定）：仅经 felo / felo-protocol 与 Harness（或薄跨进程壳）接入
```

- **依赖纪律**：`felo-protocol` 禁止引入 `tokio`、UI 依赖及回调/`Arc`/Channel；`felo-core` 禁止引入网络客户端（`reqwest`）、UI crate 与具体外围适配器实现；`felo-providers` 通过依赖倒置隔离各模型厂商 HTTP/SSE 线协议；`felo-tools` 通过依赖倒置隔离文件系统副作用、检索与平台进程控制；`felo` 仅做模块重导出（`tools` 与 `providers` 均为默认开启的可选 feature），不含业务逻辑。

## 2. 5 类核心能力边界

核心 Loop 面向 5 类薄 Trait 编程，在组合根静态装配，不引入动态插件框架或反射 DI（见 [ADR-0001](../adr/0001-static-core-loop.md)）：

| 能力边界 | 最小职责 | 核心实现 | 演进方向 |
| :--- | :--- | :--- | :--- |
| `ModelProvider` | 声明支持的 `provider` 标识并发起流式请求，输出统一 `ModelEvent`（思考增量/脱敏占位、正文增量、完整工具调用、用量、终止原因）；协议适配器自行封装与认领 `OpaqueBlock` | `OpenAiChatProvider`、`AnthropicProvider` [M1]、`ModelProviderRouter` [M1] | `OpenAiResponsesProvider`（按需） |
| `Tool` / `ToolProvider` | 声明 JSON Schema、参数与路径校验、动作意图（`ToolAction`）、预览与有界输出；按名查找与列举 | `StaticToolProvider` + `felo-tools` 6 个内置工具 | 受管后台异步 Shell [M2]、多文件 patch、文件检查点 |
| `ApprovalGate` | 接收 `PermissionEvaluator` 判为 `Ask` 的请求并异步等待人工决定（当前阶段裁决基于 `PermissionInput { action, workspace_root }` 输出 `Allow / Ask`，不接触原始 JSON；策略 `Deny` 延后至引入自定义权限规则时实现） | `InteractiveApprovalGate` + `YoloApprovalGate`（仅处理 `Ask`） | 窄范围会话级授权、策略 `Deny` 与规则持久化；Gate 保持纯交互通道 |
| `SessionStore` | 会话元数据管理、账本顺序追加、事务原子落盘与崩溃恢复 | `InMemorySessionStore` | `SqliteSessionStore` 与 WAL `SqliteDb` [M1]；新持久域共用 `SqliteDb`，各自暴露小 Trait；配置归 `Config`，不入库 |
| `ContextBuilder` | 将会话账本、项目指令（静态祖先前缀 + 按需子目录指令）与工具规格投影为模型请求 | `FullHistoryContextBuilder` | 内部接入 `Compaction` 摘要与截断边界 |

## 3. 核心 Loop 状态机与事件契约

### 3.1 运行时分工与 Turn 状态机

- **`Harness`**：对外唯一控制入口（`Clone + Send + Sync` 共享句柄），经 `Harness::builder()...spawn(rt) -> Harness` 启动后台 Actor 并返回控制句柄，提供会话管理（`create_session` / `list_sessions`）、`send(Command)`、带水位 `subscribe(session_id)` 与 `shutdown`。
- **`HarnessActor`（私有）**：多会话 Actor 独占运行时，持有全部后端资源，在后台 Tokio 任务中串行处理会话请求、增量投影与 Turn 监督。
- **`TurnRunner`（`pub(crate)`）**：推进单次 Turn 状态机；单 Session 同时仅允许 **1 个活动 Turn**，当前串行执行批内工具调用（M4 扩展只读工具并行）：

```text
[Session 空闲: active_turn = None]
  └─(收到 Submit)──→ TurnStarted ──→ ActiveTurn { id, phase: Preparing }

ActiveTurn 阶段（TurnPhase）:
Preparing → Streaming ──(无工具调用且正常结束)──→ TurnFinished(Completed) ──→ [Session 空闲]
                │
           (组装出完整工具调用批次)
                ↓
       参数校验 & PermissionEvaluator::evaluate(&PermissionInput)
        ├─(Allow)────────→ RunningTool ──(落盘结果)──→ [批内下一调用 / Preparing]
        └─(Ask)──────────→ AwaitingApproval (ApprovalGate)
                            ├─(Allow)──→ RunningTool
                            └─(Deny)───→ 落盘拒绝结果 ──→ [批内下一调用 / Preparing]

任意活动阶段 ──(收到 Cancel)──→ Cancelling ──(清理流/审批/前景子进程)──→ TurnFinished(Cancelled) ──→ [Session 空闲]
任意活动阶段 ──(可结算错误)──→ 清理并落盘 ────────────────────────────→ TurnFinished(Failed)    ──→ [Session 空闲]
```

- **对象归属分离**：`SessionSnapshot` 区分 `active_turn: Option<ActiveTurn>`、`last_turn: Option<FinishedTurn>`、`pending_approval: Option<ApprovalRequest>` 与 `assistant_draft: Option<AssistantDraft>`；通过类型分离 `TurnPhase` 与 `TurnOutcome`，由投影维护跨字段一致性。`AssistantDraft` 与 `Item::AssistantMessage` 共用有序 `blocks: Vec<AssistantBlock>`（`Thinking { text, duration_ms }` / `RedactedThinking` / `Text`），单步内无 `start/end` 流式生命周期，按相邻同类型自动合并并由单调时钟记录可见思考耗时。
- **工具调用完整性与配对**：
  - 流解码器须组装出完整工具调用与合法 JSON 后才触发 `prepare` 与审批；仅在 `EndTurn`（无工具）或 `ToolUse`（有工具且批内 `ToolCallId` 非空唯一）时提交本模型步。
  - 提案、准备、审批与执行记录以 `ItemId` 关联；`ToolCallId` 仅用于模型协议配对且可跨步复用。上下文投影校验提案与结果一一配对，快照投影校验活动 Turn 前置事实完整性。
  - 批内多工具中途 `Cancel` / `Failed` 时，须为已纳入历史的调用补齐合法终结结果：`CancelledBeforeExecution`、`CancelledDuringExecution`（协作取消，不得粗暴 drop 执行中 Future）或 `InterruptedUnknown`。
- **两阶段防竞态审批**：先以唯一 `ApprovalId` 向 `ApprovalGate` 注册等待者，再落盘并发出 `Event::ApprovalRequested`，最后异步等待决定或取消（退出自动注销）。未来引入策略 `Deny` 时须保持不触达 `ApprovalGate` 且与 `ToolCallPrepared` 同批落盘拒绝结果。

### 3.2 纯数据 `Command` / `Event` 与带水位订阅（见 [ADR-0002](../adr/0002-in-process-events-and-ui-bridge.md)）

- **UI → Core（`Command`）**：`Submit`、`Cancel`、`ResolveApproval`、`OpenSession`、`UpdateSessionModel`。`send(Command)` 仅返回受理结果（`SessionBusy` / `SessionNotFound` / `UnsupportedProvider` / `HarnessClosed`）；过期/重复 `Cancel` 与迟到/重复 `ResolveApproval` 幂等丢弃并返回 `Ok(())`；`UpdateSessionModel` 仅允许在无活动 Turn 时更新目标会话的 `provider` 与 `model`（校验 `provider` 已注册，写入 `SessionStore` 后若已挂载则经会话级路径发布 `Event::SessionModelUpdated`）。可结算运行期故障走 `ErrorRaised` + `TurnFinished(Failed)`；账本异常或任务 panic 触发故障隔离并销毁内存投影，由消费端重同步。
- **Core → UI（`EventEnvelope` / `Event`）**：携带 `session_id`、可选 `turn_id`（Turn 级事件均携带；会话级事件如 `SessionModelUpdated` 为 `None`，共享同一 `stream_epoch` 与单调 `event_seq` 定序）；包含纯数据元信息事件（如 `InstructionsLoaded`，仅透传路径/字节/截断摘要，不广播指令正文）。
- **原子快照订阅与换代**：`HarnessActor` 单点串行增量维护已挂载投影、定序并原子构建 `(SessionSnapshot, EventReceiver)`。消费端仅应用同 `stream_epoch` 且 `event_seq > last_event_seq` 的事件。`stream_epoch` 在首次挂载或卸载/故障重建时递增；无活动 Turn 且无订阅者的投影按惰性上限淘汰，下次访问重建并换代。
- **纯可序列化纪律**：`Command`、`Event` 与 `SessionSnapshot` 仅含 JSON 友好纯数据。

## 4. 前后端事件桥接（`EventBridge`）与背压 [M3]

无论未来前端技术栈如何，均遵循同一桥接约束：

- **所有权隔离**：`HarnessActor` 独占业务状态与异步 I/O；前端仅经 `Harness` 维护只读视图投影 `SessionView`。
- **双优先级与合批**：密集 `TextDelta` / `ThinkingDelta` 按 `item_id` 合批刷新（不破坏水位与终态顺序）；`Cancel` 及 `ApprovalRequested` / `TurnFinished` 不受渲染积压阻塞；慢消费者 `Lagged` 时直接从 `SessionSnapshot` 重同步。
- **生命周期解耦**：关窗/切会话仅结束订阅；显式停止或应用退出由 `Harness` 统一取消并回收受管资源。

## 5. 内置工具、乐观锁与 Shell 执行

| 机制 | 架构契约与边界 |
| :--- | :--- |
| **内置工具与权限映射** | `felo-tools` 提供 6 个工具：只读 `read` / `glob` / `grep`（`ToolAction::Read`）、写入 `edit` / `write`（`ToolAction::Modify` / `ToolAction::Create`）、命令 `shell`（`ToolAction::Shell`）。 |
| **路径规范化与工作区边界** | 文件工具将路径规范化为真实绝对路径（消解 `..` 与 symlink）写入 `ToolAction`（工作区内预览用相对路径，工作区外用完整真实路径）；`prepare` 可读取预览所需信息。`PermissionEvaluator` 统一裁决：工作区内 `Read` 自动 `Allow`，工作区外 `Read` 及全部 `Create` / `Modify` / `Shell` 进 `Ask`。 |
| **编辑与乐观冲突检测** | `read` 输出带行号与短行哈希（`grep` 命中行附 `hashline`）。`edit` 基于 `hashline` 生成多处修改后的内容，落盘前通过文件级 SHA-256 尽力检测冲突，检测到冲突时拒绝覆盖并交模型重读。文件通过原子重命名替换，校验与重命名之间仍存在并发覆盖窗口。`write` 排他新建，禁止覆盖已有文件。后端基于 `before / after` 生成有界 diff。 |
| **只读检索边界** | `glob` 按路径与 `.gitignore` 过滤，不读取文件内容；`grep` 遵循 `.gitignore` 并跳过二进制文件。两者均不跟随符号链接、硬排除 `.git`，受命中数、输出字节与超时约束，禁止透传任意 CLI 参数。 |
| **前景 `shell` 与 `ShellExecutor`** | 当前为一次性前景非交互 `shell`（关闭 `stdin`），经 `ShellExecutor` 纯值接口隔离平台执行（不泄漏进程句柄），支持可配默认/最大超时。并发 drain `stdout` / `stderr`，按原始字节预算保留头尾并设总展示上限防非 UTF-8 膨胀，附截断元信息。非零退出与外部信号终止返回 `Ok(ToolOutput)` 供模型自愈；超时返回 `Err(ToolError::Timeout)`（附有界摘要）；取消返回 `Err(ToolError::Cancelled)`。 |
| **进程清理与能力边界** | Unix 使用零 `unsafe` 独立进程组管理；超时或取消时在回收直接子进程前完成进程组优雅终止、宽限升级强杀及有限收尾 drain。明确边界：不兜底主动 `setsid()` 或关管道逃逸的后台后代，也不覆盖宿主遭 `SIGKILL` 骤停。Windows 进程树清理（Job Object）归 M5。 |

### 5.1 受管后台 Shell 演进约束（M2 / M4）

未来演进须严守 4 条不变量（具体 Schema、队列与表结构留待对应里程碑细化）：

1. **会话归属与非阻塞**：归属 Session 且不占活动 Turn 槽位，运行期间可继续对话；首版仅支持显式后台启动，不自动超时转后台。
2. **启动与终态分离记账**：工具调用仅结算启动结果与任务标识，后台终态独立记录，禁止对同一工具项重复写入 `ToolExecutionFinished`。
3. **独立控制、统一定序与禁重放**：状态变更与完成通知经 `HarnessActor` 会话级路径统一定序，独立停止绕过 Turn 锁；应用退出统一回收受管进程组；崩溃重启后禁止凭旧 PID/PGID 发信号或自动重放。
4. **有界日志与受控续接**：输出流式写入会话隔离的有界受管日志（写满时不得反压卡死子进程）；M4 自动续接须分离终态与唤醒资格，具备跨 Turn 递归上限与 Cancel/Stop 抑制。

## 6. SQLite 持久化与配置边界 [M1]（见 [ADR-0003](../adr/0003-sqlite-intent-first-persistence.md)）

- **配置与事务分离**：端点、密钥与偏好归 `Config`（不入库）；会话与账本由共享 `SqliteDb`（`rusqlite` bundled + WAL）承载，对外暴露 `SessionStore`。
- **双表映射**：`sessions` 存 `Session` 元数据与 Provider/模型偏好；`journal_records` 以 `(session_id, record_seq)` 唯一递增存全部确定事实（`JournalEntry`，含 `AssistantMessageCommitted` 的 `blocks` 与 `opaque_blocks`、以及按需加载的子目录指令 `ScopedInstructionsLoaded` 以支持跨重启去重）；流式 `TextDelta` / `ThinkingDelta` 不落盘。
- **原子追加与意图先落盘**：同步跃迁经 `append_entries` 原子追加并在提交后发事件。`ToolCallPrepared` 每调用至多落盘一次，与首次审批、执行意图或提前终结同批提交；工具执行前必先提交 `ToolExecutionStarted`，结束后独立提交结果。
- **恢复不变量**：加载时校验 `schema_version` 与 `record_seq` 连续性；未结算提案中，有 `ToolExecutionStarted` 无结果的补写 `InterruptedUnknown`（**禁自动重放副作用**），无执行意图的补写 `CancelledBeforeExecution`，并关闭未终结 Turn。

## 7. Provider 协议适配器隔离

- **端点路由与线协议分离**：`Session.provider` 与 `ModelRequest.provider` 表示配置端点/路由名（如 `"openai"`、`"deepseek"`、`"anthropic"`），由静态组合路由器 `ModelProviderRouter`（实现 `ModelProvider`）按名转发；底层线协议适配器（`OpenAiChatProvider` 负责 `/v1/chat/completions`，`AnthropicProvider` [M1] 负责 `/v1/messages`）只关心各自线协议编解码，同一协议可挂多个端点。
- **不透明续传块（`OpaqueBlock`）**：适配器随 assistant 消息附带带版本号与线协议标识的私有续传数据，`SessionStore` 原样存取、`ContextBuilder` 仅提取 `AssistantBlock::Text` 作为模型正文并原样透传 `OpaqueBlock`（绝不将 `Thinking` 混入正文）。各协议适配器在请求序列化边界自行筛选可识别的 `OpaqueBlock` 并按本线协议清洗消息结构（如 Anthropic 原样回传 `thinking`/`redacted_thinking`、支持可选 `AnthropicThinking` 请求配置、合并相邻 `User`/`ToolResult`、跳过过滤后的空 `Assistant`；`OpenAiChatProvider` 按 `reasoning_content` → `reasoning` → `reasoning_text` 解析思考流且同 chunk 先于 `content` 发出，并仅对当前 Turn 即最后一个 `User` 之后的工具续轮回填 `reasoning_content`），`TurnRunner` 与 UI 不解析其内部结构。
- **三层错误隔离**：区分回传模型自愈的 `ToolError`、终止当前回合的 `ProviderError` 与内核控制/账本错误 `CoreError`。
