# Agent Harness 外部调研归档

> **归档说明**：本文档仅保留截至 2026-11-26 核实的外部产品与协议一手事实及参考链接，**不作为 `felo` 当前规格依据**；现行架构与取舍以 `.compass/spec/` 和 `.compass/adr/` 为准。
>
> 调研口径：`dsh` 锚定官方 `master` 分支 `4b399c39a6d1479cd84ca591b4d7c88e24d38a96`；OpenCode 取自所查 `dev` 快照；均基于公开文档与源码，未实测性能与故障恢复。

## 1. 现代代表性产品横向对比表

| 产品 / 技术栈 | 核心 Loop 与事件 | 代表性最小工具 | 审批 | 持久化与上下文 | 架构特色 |
|---|---|---|---|---|---|
| **Zed Agent** · Rust / GPUI | 内置 `ThreadEvent` 区分正文、thinking、工具、授权、压缩和停止。外部 Agent 通过 ACP 接入 | `read_file`、`find_path`、`grep`、`list_directory`、`edit_file`、`terminal` | 工具及输入规则支持 allow / deny / confirm，工具卡内可允许或拒绝一次 | `threads.db`，部分线程数据用 zstd 编码。支持自动和手动压缩、历史恢复 | 原生 Agent Panel 将消息、工具、diff、审批连在同一条时间线。 [Agent Panel][zed-panel] · [Tools][zed-tools] · [Permissions][zed-perm] · [ThreadEvent][zed-thread] · [数据库][zed-db] |
| **OpenAI Codex CLI** · Rust / TUI | App Server 的 JSON-RPC 区分 Thread、Turn、Item，提供条目流、`turn/interrupt` 和 `thread/resume` | Shell 覆盖读取、检索和验证，`apply_patch` 支持文件增改删 | 命令与文件审批分开，支持一次、会话级、`Decline` 和 `Cancel` | 本地 JSONL rollout，可配置自动压缩阈值，有摘要压缩实现 | 同一内置 Harness 服务多个界面，有明确的回合与条目生命周期。 [Harness][codex-arch] · [App Server][codex-app] · [审批][codex-item] · [Patch][codex-patch] · [Rollout][codex-rollout] · [配置][codex-config] |
| **Claude Code** · CLI / TUI，内部实现语言与 UI 框架未核实 | 官方描述收集上下文、行动和验证。`Esc` 可中断，CLI 有 `stream-json` 及可选部分消息 | `Read`、`Edit`、`Write`、`Bash`。文档列出 `Glob` / `Grep`，注明 macOS、Linux、WSL 默认不提供这两个独立工具 | Ask / Allow / Deny，授权保存范围随动作而异，多数单次决定可附注释 | 明文 JSONL，恢复、分叉、自动与手动压缩，另有文件检查点 | 停止、重新打开会话、文件回退是独立交互。 [工作原理][claude-loop] · [CLI][claude-cli] · [Tools][claude-tools] · [Permissions][claude-perm] · [交互模式][claude-interactive] |
| **OpenCode** · TypeScript / OpenTUI + Solid，所查 `dev` 桌面包为 Electron + Solid | 服务端会话命令和事件。协调器区分接受中断与清理完毕，API 区分易失事件流和实验性持久日志 | `read`、`glob`、`grep`、`edit`、`write`、Shell，支持的 GPT 模型可用 `patch` | `allow` / `ask` / `deny`。回复 `once` / `always` / `reject`，`always` 保存项目规则，拒绝可附反馈 | SQLite 会话、消息与内容分片，压缩用摘要和近期原文，另有溢出与后台摘要路径 | 同一会话可由不同客户端驱动，适合比较订阅、恢复和投影。 [CLI 包][oc-cli] · [桌面包][oc-desktop] · [API][oc-api] · [执行协调器][oc-run] · [Tools][oc-tools] · [权限][oc-perm] · [会话表][oc-sql] · [压缩][oc-compact] |
| **Pi** · TypeScript / TUI，同进程 SDK 与子进程 RPC | 流式消息和工具生命周期，经 `AbortSignal` 取消。JSONL RPC 区分低层 `agent_end` 与完全稳定的 `agent_settled` | 编码工具工厂为 `read`、`bash`、`edit`、`write`，另有 `grep`、`find`、`ls` | 默认可直接执行，扩展可拦截 `tool_call`、请求确认并返回 `reason` | JSONL 树形会话，摘要记录关联保留边界，原始记录可查阅 | 内置循环小而明确，扩展可接入工具、策略、Provider 和 UI。 [How Pi Works][pi-loop] · [Loop][pi-agent] · [RPC][pi-rpc] · [工具][pi-tools] · [Security][pi-security] · [Extensions][pi-ext] · [会话格式][pi-session] |
| **Goose** · Rust 核心 / CLI，Electron + React 桌面端 | 内置循环组织 Provider 请求与工具回传，`goose acp` 通过 stdio 服务外部客户端 | 默认 Developer 扩展含 `shell`、`write`、精确替换 `edit` 和 `tree`，可经 Shell 检索 | Autonomous、Manual、Smart 等模式，支持细粒度工具权限。查证文档标注默认 Autonomous | SQLite 供桌面与 CLI 互开会话，支持阈值触发和手动压缩 | 独立桌面交互参照，内联工具确认展示工具参数。 [架构][go-arch] · [桌面包][go-desktop] · [工具][go-tools] · [权限][go-perm] · [会话][go-session] · [压缩][go-compact] |
| **`dsh` / DeepSeek Harness** · TypeScript / Node Host，React Web，Electron 桌面 | Cordis 插件组合，默认 `dsh-agent-loop` 管回合与步骤。Web 普通调用走 HTTP，流走复用 WS。SDK 另有 stdio JSON-RPC | 基础组合有 `read`、`write`、`edit`、`glob`、`grep`、`bash` 或 `pwsh`。另有可选 PTY 能力 | sandbox 与审批策略分开，`ctx.approval` 单次授权，`ask` / `never` 会话策略，无法取得授权时拒绝 | 标准组合默认 JSONL 后端，通常用 zstd。可切换 SQLite；有上下文投影、自动摘要、工具结果裁剪和溢出恢复 | Agent Loop、工具、存储、Host 与客户端能力均通过插件服务组合。 [仓库][dsh-repo] · [架构][dsh-arch] · [Web Gateway][dsh-gateway] · [SDK 协议][dsh-sdk] · [基础组合][dsh-base] · [工具目录][dsh-tools] · [审批][dsh-approval] · [JSONL][dsh-jsonl] · [SQLite][dsh-sql] · [压缩][dsh-compact] |

## 2. `dsh`（DeepSeek Harness）专项分析与架构范式对照

### 已核实事实

官方仓库由 `deepseek-ai` 发布，README 标注 MIT 和 **developer preview**，并明确预告兼容性变化。下文以固定源码快照为准，`微内核` 是对其 Cordis 装配方式的架构归类。 [官方仓库][dsh-repo] · [官方文档站][dsh-site] · [架构][dsh-arch]

| 专项 | 已核实机制 |
|---|---|
| **Cordis 与插件生命周期** | 插件通过 `ctx` 注册服务、类型化事件和可撤销 effect。Profile 由有序 bundle 与 patch 组合，模型适配器、工具、审批、存储、默认 Loop 都是插件。能力接口可分服务定义、实现和调用方。持久 `SessionEvent`、运行时 `agent/*`、能力拦截事件各有用途。 [架构][dsh-arch] · [Cordis Primer][dsh-cordis] · [Capability Seams][dsh-seams] |
| **Host 与客户端协议** | Web 客户端普通 Remote 调用通过 HTTP `POST /api/<namespace>/<method>`，流式调用由 `/api/remote.mux` WebSocket 复用。Host 用 `@Remote` 等声明并生成客户端调用面。桌面启动独立的 Node-mode Host，carrier 可由 shell 提供。SDK 是另一条协议，使用换行分帧的 stdio JSON-RPC 2.0。SDK 所查协议没有独立 prompt-cancel 或 per-session close 方法，不能据此推断 Web 的取消能力。 [架构][dsh-arch] · [API Gateway][dsh-gateway] · [Connection][dsh-conn] · [SDK 协议][dsh-sdk] · [SDK Server][dsh-sdk-server] |
| **Loop、取消与恢复** | 默认 Loop 将一个 Turn 拆成零或多个 Step。Step 包含模型请求及其发出的工具调用。运行历史由会话事件派生。客户端可按序读取持久历史，并跟随会话流。Loop 恢复时为未完成调用补齐结果，区分 `TOOL_NOT_STARTED`、`ABORTED_BEFORE_DISPATCH` 与 `TOOL_OUTCOME_UNKNOWN`，保留原始故障。 [架构][dsh-arch] · [Agent Loop][dsh-agent] · [Session Controller][dsh-session] |
| **有状态终端** | `dsh-terminal` 提供 owner-scoped 会话，`dsh-terminal-bash` 启动持久 bash 或 pwsh 并保留 `cwd`、环境、交互子进程及有界输出。所查文档描述了终端输入就绪检测、前景进程组中断和等待清理。会话限于一个 Harness 进程，重启后消失。模型可调用的 `dsh-tool-terminal` 是可选实验能力，base 的常规命令工具使用一次性 Shell。 [Terminal 包族][dsh-terminal] · [PTY 后端][dsh-pty] · [工具目录][dsh-tools] · [实验终端工具][dsh-tool-terminal] |
| **审批与权限** | `tools/pre-execute`、sandbox、审批和执行 guard 约束工具启动。`ctx.approval` 记录 `approval/asked` / `approval/decided`，结果为 `allowed-once`、`rejected`、`cancelled` 或 `unavailable`。会话的 `ask` / `never` 控制是否询问，`never` 会拒绝要求审批的动作。该接口的 `reason` 来自发起工具或策略；其结果类型未提供类似 Claude Code 的用户拒绝备注。通用 Web 卡片的可选 Always 按钮不能据此解释为该工具接口有永久 grant。 [执行流水线][dsh-pipeline] · [Approval][dsh-approval] · [权限预设][dsh-presets] · [Web 审批卡][dsh-approval-ui] |
| **会话与上下文** | `SessionEvent` 是追加记录。标准 JSONL 后端支持单会话写者、内核写者锁、可选明文、校验的 zstd 帧及格式代际迁移。SQLite 后端可在同一服务契约下替换，并支持导入。默认压缩按模型窗口、输出预留与余量确定触发点，可先裁剪大工具结果，再摘要较早的完整交互。保留近期原文，支持手动压缩及有界的溢出重试。项目指令插件支持源码所述的全局和项目路径 `AGENTS.md` / `CLAUDE.md`。 [JSONL][dsh-jsonl] · [写入实现][dsh-storage] · [SQLite][dsh-sql] · [Compaction Basic][dsh-compact] · [Agent Instructions][dsh-instructions] |

### 对 `felo` 的设计推断

| 权衡 | `dsh` 式动态插件组合 | Zed / Codex / Pi 的内置默认循环 | `felo` V1 取舍 |
|---|---|---|---|
| **装配成本** | 同一能力可由不同 profile、后端或载体提供。服务注入、卸载顺序、配置生效和组合测试也是平台职责。 | 默认回合从固定核心入口启动。Zed 有外部 ACP，Codex 有 App Server，Pi 有扩展和 SDK，各自仍有清晰的内置循环。 | **学能力边界。** 让 Provider、工具和持久化各自拥有协议，使循环可单独测试。固定装配，延后通用服务注册表、热卸载、插件分发和多 profile。 |
| **状态所有权** | Session 日志、运行态事件和 UI 投影分开，复杂客户端可各取所需。 | Thread / Turn / Item 或对应的会话事件可直接支持一条消息流。 | **学持久事实与 UI 投影的区分。** 保留提交顺序、稳定 ID、恢复语义；V1 以进程内事件和快照完成 UI 解耦，延后 HTTP/WS、stdio RPC 和 ACP。 |
| **执行边界** | 持久 PTY 需要显式 owner、输入就绪、输出缓存、取消、终止和 teardown，适合交互式工具场景。 | 最小编码任务可以通过一次性命令完成，具体产品也可继续扩展终端能力。 | **学 owner 与清理责任。** 每个命令从创建起归属一个回合。首版只做受审批的一次性 Shell，延后终端会话、作业面板和后台交互。 |
| **恢复与演进** | 可替换存储、格式代际和崩溃修复都有明确所有者。 | 追加日志和单独的上下文构造已能支持恢复与压缩。 | **学对未知结果和持久边界的明确表达。** 用一个可验证的存储格式覆盖首版恢复；跨后端迁移、压缩文件代际和插件自定义投影留到有需求时。 |

范式对照来自各产品公开设计，关于验证成本和适用规模是对 `felo` 的推断。`dsh` 各操作系统的真实 PTY 清理效果、所有 profile 的实际启用项、以及未来协议兼容性均未实测。 [dsh 架构][dsh-arch] · [Zed Agent Panel][zed-panel] · [Codex Harness][codex-arch] · [Pi Agent Loop][pi-agent]

## 3. 关键维度已核实事实

- **用户心智模型**：Codex 的 Thread / Turn / Item 区分持久会话、一次用户发起的工作和可独立更新的条目。`dsh` 为 Workspace 保存稳定 ID、规范路径和会话成员关系，并在 Turn 内划分模型 Step。Claude Code 会话与工作目录关联。Zed 将线程历史按项目组织。 [Codex App Server][codex-app] · [dsh Workspace][dsh-workspace] · [dsh 架构][dsh-arch] · [Claude Code 工作原理][claude-loop] · [Zed Agent Panel][zed-panel]
- **交互、审批与中断**：Zed 的 GPUI 列表呈现增量消息、可折叠工具和内联审批。Goose 独立桌面端也把工具确认置于消息区，输入区有停止操作。Claude Code 不少单次审批可附注释，OpenCode 的拒绝回复可附反馈，Codex 将继续本轮的 `Decline` 和终止本轮的 `Cancel` 分开。ACP 同样有工具状态、权限请求和取消约定。 [Zed ThreadView][zed-view] · [Goose ChatInput][go-chat] · [Goose 工具确认][go-confirm] · [Claude Code Permissions][claude-perm] · [OpenCode Permissions][oc-perm] · [Codex 审批协议][codex-item] · [ACP Tool Calls][acp-tool]
- **上下文压缩与项目指令**：Pi 显示窗口使用情况，以 `contextWindow - reserveTokens` 触发压缩，并保存摘要和保留边界。Goose 默认触发值为窗口的 80% 与 225,000 token 取较小者。Zed、Claude Code、`dsh` 都提供自动与手动压缩路径。Codex、Zed 和 OpenCode 支持 `AGENTS.md`；OpenCode 支持同目录 `CLAUDE.md` 回退，Claude Code 也在文档列出的条件下支持 `AGENTS.md`。 [Pi Sessions][pi-sessions] · [Pi Compaction][pi-compact] · [Goose 压缩][go-compact] · [Zed Agent Panel][zed-panel] · [Claude Code 工作原理][claude-loop] · [dsh Compaction][dsh-compact] · [Codex AGENTS.md][codex-agents] · [Zed Instructions][zed-rules] · [OpenCode Instructions][oc-rules] · [Claude Code Memory][claude-memory]
- **分层、Loop 与取消**：Codex 将执行循环放在共享 Harness 并对客户端公开协议，`turn/interrupt` 请求与终态分开；OpenCode 中断成功可早于清理完毕；Pi 区分低层运行结束与 Agent 稳定，有进程内 SDK 与外部 RPC；`dsh` 用显式能力边界隔开定义、实现与调用方，区分已提交事件与运行态并在失败时补齐结果。 [Codex Harness][codex-arch] · [Codex App Server][codex-app] · [OpenCode 执行协调器][oc-run] · [Pi Agent Loop][pi-agent] · [Pi RPC][pi-rpc] · [dsh Capability Seams][dsh-seams] · [dsh Agent Loop][dsh-agent] · [Cargo Workspaces][cargo-workspaces]
- **异步桥接与背压**：Zed 的 `gpui_tokio` 将 `Send` future 提交给 Tokio，再包装为 GPUI `Task`（丢弃时 abort Tokio 任务）。GPUI 支持前景 Entity 更新、背景 `Send` 执行器与 `ListState` 锚点测量。Tokio 有界 `mpsc` 提供背压，`CancellationToken` 提供协作取消。 [Zed Tokio 桥接][zed-bridge] · [GPUI Async Context][gpui-async] · [GPUI List][gpui-list] · [Tokio mpsc][tokio-mpsc] · [CancellationToken][tokio-cancel]
- **工具截断与子进程清理**：Claude Code 和 OpenCode 提供精确替换，Codex `apply_patch` 承载多文件变更；OpenCode、Pi、Codex 均限制读取/输出字节或行数并附截断提示。Tokio 默认允许丢弃 `Child` 后进程继续，`kill_on_drop` 仅作用于直接 child；POSIX `kill` 支持按进程组发信号，Windows Job Object 可管理进程集合并受关联/breakaway 规则约束。 [Claude Code Tools][claude-tools] · [OpenCode Tools][oc-tools] · [Codex Patch][codex-patch] · [Pi 截断][pi-truncate] · [Codex 截断][codex-truncate] · [Tokio Child][tokio-child] · [Tokio Command][tokio-command] · [Unix CommandExt][unix-command] · [POSIX kill][posix-kill] · [Windows Job Objects][windows-jobs]
- **持久化与原子提交**：Codex、Claude Code 与 Pi 使用 JSONL；Zed、OpenCode 和 Goose 使用 SQLite。`dsh` 的 JSONL 后端显式维护写者租约与撕裂尾修复，Loop 对未知副作用写入合成工具结果；Rust `File` 提供 `sync_data`/`sync_all`，SQLite 原生提供事务原子提交。 [Codex Rollout][codex-rollout] · [Claude Code 工作原理][claude-loop] · [Pi 格式][pi-session] · [Zed 数据库][zed-db] · [OpenCode 会话表][oc-sql] · [Goose 会话][go-session] · [dsh JSONL][dsh-jsonl] · [dsh JSONL 写入实现][dsh-storage] · [Rust File][rust-file] · [SQLite Atomic Commit][sqlite-atomic]

## 4. 主流模型 Provider 协议对照（已核实事实）

| 协议 | 流式文本 / 完成 | 工具与续传 |
|---|---|---|
| **OpenAI Responses** | 语义事件如 `response.output_text.delta`，以响应级完成、失败或不完整状态结算 | 按 item 汇聚 `function_call` 参数，结果经 `function_call_output.call_id` 回传。reasoning item 独立，按模型及存储模式保留所需 item 或加密内容，也可用 `previous_response_id` 续接。可见摘要受能力与配置影响。 [Streaming][oa-stream] · [Function Calling][oa-call] · [Reasoning][oa-reason] |
| **OpenAI Chat Completions** | `choices[].delta.content`、`finish_reason`。可请求流末尾 usage | 按工具调用 `index` 聚合 `delta.tool_calls`，assistant 历史保留 `tool_calls`，结果经 `role: "tool"` 与 `tool_call_id` 回传。官方结构提供 reasoning token 用量，续传接口与 Responses 的独立 reasoning item 有别。 [Chat Completions][oa-chat] · [Function Calling][oa-call] |
| **Anthropic Messages** | `message_start`、带 index 的 `content_block_*`、`message_delta`、`message_stop`。`message_delta.usage` 为累计值 | 聚合 `tool_use` 的输入分片。紧随其后的 `user` 消息先放 `tool_result`，按 `tool_use_id` 配对并可设置 `is_error`。工具续轮按原顺序完整保留相应 thinking block、signature 和适用的 `redacted_thinking`。 [Streaming][an-stream] · [Handle Tool Calls][an-tool] · [Thinking][an-think] · [Token Counting][an-count] |

## 5. 参考来源

- **DeepSeek Harness** · [官方仓库][dsh-repo] · [官方文档站][dsh-site] · [架构][dsh-arch] · [Cordis Primer][dsh-cordis] · [Capability Seams][dsh-seams] · [API Gateway][dsh-gateway] · [Connection][dsh-conn] · [SDK 协议][dsh-sdk] · [SDK Server][dsh-sdk-server] · [Agent Loop][dsh-agent] · [Workspace][dsh-workspace] · [Session Controller][dsh-session] · [基础组合][dsh-base] · [工具目录][dsh-tools]
- **DeepSeek Harness 执行与存储** · [工具流水线][dsh-pipeline] · [Approval][dsh-approval] · [权限预设][dsh-presets] · [Web 审批卡][dsh-approval-ui] · [Terminal 包族][dsh-terminal] · [PTY 后端][dsh-pty] · [实验终端工具][dsh-tool-terminal] · [JSONL][dsh-jsonl] · [JSONL 写入实现][dsh-storage] · [SQLite][dsh-sql] · [Compaction Basic][dsh-compact] · [Agent Instructions][dsh-instructions]
- **Zed / GPUI** · [Agent Panel][zed-panel] · [Tools][zed-tools] · [Tool Permissions][zed-perm] · [Instructions][zed-rules] · [`ThreadEvent`][zed-thread] · [`ThreadsDatabase`][zed-db] · [`ThreadView`][zed-view] · [`gpui_tokio`][zed-bridge] · [GPUI List][gpui-list] · [GPUI Async Context][gpui-async]
- **OpenAI Codex** · [Harness 架构][codex-arch] · [App Server][codex-app] · [审批与安全][codex-security] · [配置参考][codex-config] · [AGENTS.md][codex-agents] · [审批协议][codex-item] · [Rollout Recorder][codex-rollout] · [Apply Patch][codex-patch] · [输出截断][codex-truncate]
- **Claude Code** · [工作原理][claude-loop] · [CLI Reference][claude-cli] · [Tools Reference][claude-tools] · [Permissions][claude-perm] · [Interactive Mode][claude-interactive] · [Memory][claude-memory]
- **OpenCode** · [Server API][oc-api] · [Tools][oc-tools] · [Permissions][oc-perm] · [Instructions][oc-rules] · [CLI 包][oc-cli] · [Desktop 包][oc-desktop] · [执行协调器][oc-run] · [会话表][oc-sql] · [压缩实现][oc-compact]
- **Pi** · [How Pi Works][pi-loop] · [Agent Loop 源码][pi-agent] · [RPC][pi-rpc] · [工具定义][pi-tools] · [输出截断][pi-truncate] · [Security][pi-security] · [Extensions][pi-ext] · [Sessions][pi-sessions] · [会话格式][pi-session] · [Compaction][pi-compact]
- **Goose** · [架构][go-arch] · [Developer 工具][go-tools] · [权限][go-perm] · [会话][go-session] · [压缩][go-compact] · [桌面包][go-desktop] · [输入组件][go-chat] · [工具确认组件][go-confirm]
- **协议与模型 API** · [ACP Prompt Turn][acp-turn] · [ACP Tool Calls][acp-tool] · [OpenAI Streaming][oa-stream] · [OpenAI Function Calling][oa-call] · [OpenAI Reasoning][oa-reason] · [OpenAI Chat Completions][oa-chat] · [Anthropic Streaming][an-stream] · [Anthropic Handle Tool Calls][an-tool] · [Anthropic Thinking][an-think] · [Anthropic Token Counting][an-count]
- **Rust 与系统机制** · [Cargo Workspaces][cargo-workspaces] · [Tokio mpsc][tokio-mpsc] · [CancellationToken][tokio-cancel] · [Tokio Child][tokio-child] · [Tokio Command][tokio-command] · [Unix CommandExt][unix-command] · [POSIX kill][posix-kill] · [Windows Job Objects][windows-jobs] · [Rust File][rust-file] · [SQLite Atomic Commit][sqlite-atomic]

[dsh-repo]: https://github.com/deepseek-ai/deepseek-harness
[dsh-site]: https://deepseek-harness.github.io/deepseek-harness/
[dsh-arch]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/docs/architecture.md
[dsh-cordis]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/docs/cordis-primer.md
[dsh-seams]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/docs/capability-seams.md
[dsh-gateway]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/docs/api-gateway.md
[dsh-conn]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/packages/client/connection/README.md
[dsh-sdk]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/packages/sdk/protocol/README.md
[dsh-sdk-server]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/packages/sdk/server/README.md
[dsh-agent]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/packages/core/agent-loop/README.md
[dsh-workspace]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/docs/subsystems/workspace.md
[dsh-session]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/packages/api/session-controller/README.md
[dsh-base]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/packages/bundle/base/README.md
[dsh-tools]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/docs/tool-catalog.md
[dsh-pipeline]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/docs/tool-execution-pipeline.md
[dsh-approval]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/docs/subsystems/approval.md
[dsh-presets]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/docs/subsystems/permission-presets.md
[dsh-approval-ui]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/packages/client/ui-approval/README.md
[dsh-terminal]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/packages/terminal/README.md
[dsh-pty]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/packages/terminal/terminal-bash/README.md
[dsh-tool-terminal]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/packages/experimental/tool-terminal/README.md
[dsh-jsonl]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/packages/session/session-persistence-jsonl/README.md
[dsh-storage]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/packages/session/session-persistence-jsonl/src/storage.ts
[dsh-sql]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/packages/session/session-persistence-sqlite/README.md
[dsh-compact]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/packages/compaction/compaction-basic/README.md
[dsh-instructions]: https://github.com/deepseek-ai/deepseek-harness/blob/4b399c39a6d1479cd84ca591b4d7c88e24d38a96/packages/context/agent-instructions/README.md
[zed-panel]: https://zed.dev/docs/ai/agent-panel
[zed-tools]: https://zed.dev/docs/ai/tools
[zed-perm]: https://zed.dev/docs/ai/tool-permissions
[zed-rules]: https://zed.dev/docs/ai/instructions
[zed-thread]: https://github.com/zed-industries/zed/blob/main/crates/agent/src/thread.rs#L915
[zed-db]: https://github.com/zed-industries/zed/blob/a3ce8d5e88e35697b2ba1cf9cb3c6816089b8281/crates/agent/src/db.rs#L461
[zed-view]: https://github.com/zed-industries/zed/blob/a3ce8d5e88e35697b2ba1cf9cb3c6816089b8281/crates/agent_ui/src/conversation_view/thread_view.rs
[zed-bridge]: https://github.com/zed-industries/zed/blob/a3ce8d5e88e35697b2ba1cf9cb3c6816089b8281/crates/gpui_tokio/src/gpui_tokio.rs
[gpui-list]: https://github.com/zed-industries/zed/blob/main/crates/gpui/src/elements/list.rs
[gpui-async]: https://github.com/zed-industries/zed/blob/main/crates/gpui/src/app/async_context.rs
[codex-arch]: https://openai.com/index/unlocking-the-codex-harness/
[codex-app]: https://learn.chatgpt.com/docs/app-server
[codex-security]: https://learn.chatgpt.com/docs/agent-approvals-security
[codex-config]: https://learn.chatgpt.com/docs/config-file/config-reference
[codex-agents]: https://learn.chatgpt.com/docs/agent-configuration/agents-md
[codex-item]: https://github.com/openai/codex/blob/af71942309704997f4bdc86c020717646423c080/codex-rs/app-server-protocol/src/protocol/v2/item.rs#L71
[codex-rollout]: https://github.com/openai/codex/blob/af71942309704997f4bdc86c020717646423c080/codex-rs/rollout/src/recorder.rs
[codex-patch]: https://github.com/openai/codex/blob/af71942309704997f4bdc86c020717646423c080/codex-rs/apply-patch/src/lib.rs
[codex-truncate]: https://github.com/openai/codex/blob/main/codex-rs/utils/output-truncation/src/lib.rs
[claude-loop]: https://code.claude.com/docs/en/how-claude-code-works
[claude-cli]: https://code.claude.com/docs/en/cli-reference
[claude-tools]: https://code.claude.com/docs/en/tools-reference
[claude-perm]: https://code.claude.com/docs/en/permissions
[claude-interactive]: https://code.claude.com/docs/en/interactive-mode
[claude-memory]: https://code.claude.com/docs/en/memory
[oc-api]: https://opencode.ai/docs/api
[oc-tools]: https://opencode.ai/docs/tools/
[oc-perm]: https://opencode.ai/docs/permissions/
[oc-rules]: https://opencode.ai/docs/instructions/
[oc-cli]: https://github.com/anomalyco/opencode/blob/44344bd22d37da2dd6098e8d4b8b0236a3e143e0/packages/cli/package.json
[oc-desktop]: https://github.com/anomalyco/opencode/blob/44344bd22d37da2dd6098e8d4b8b0236a3e143e0/packages/desktop/package.json
[oc-run]: https://github.com/anomalyco/opencode/blob/44344bd22d37da2dd6098e8d4b8b0236a3e143e0/packages/core/src/session/run-coordinator.ts
[oc-sql]: https://github.com/anomalyco/opencode/blob/44344bd22d37da2dd6098e8d4b8b0236a3e143e0/packages/core/src/session/sql.ts
[oc-compact]: https://github.com/anomalyco/opencode/blob/44344bd22d37da2dd6098e8d4b8b0236a3e143e0/packages/core/src/session/compaction.ts
[pi-loop]: https://github.com/earendil-works/pi/blob/main/packages/coding-agent/docs/how-pi-works.md
[pi-agent]: https://github.com/earendil-works/pi/blob/main/packages/agent/src/agent-loop.ts
[pi-rpc]: https://github.com/earendil-works/pi/blob/main/packages/coding-agent/docs/rpc.md
[pi-tools]: https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/tools/index.ts
[pi-truncate]: https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/tools/truncate.ts
[pi-security]: https://github.com/earendil-works/pi/blob/main/packages/coding-agent/docs/security.md
[pi-ext]: https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/docs/extensions.md
[pi-sessions]: https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/docs/sessions.md
[pi-session]: https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/docs/session-format.md
[pi-compact]: https://github.com/earendil-works/pi/blob/main/packages/coding-agent/docs/compaction.md
[go-arch]: https://github.com/block/goose/blob/51f875e6628623ab7a378255b86b6519a4f0c17f/documentation/docs/goose-architecture/goose-architecture.md
[go-tools]: https://github.com/block/goose/blob/51f875e6628623ab7a378255b86b6519a4f0c17f/documentation/docs/mcp/developer-mcp.md
[go-perm]: https://github.com/block/goose/blob/51f875e6628623ab7a378255b86b6519a4f0c17f/documentation/docs/guides/managing-tools/goose-permissions.md
[go-session]: https://github.com/block/goose/blob/51f875e6628623ab7a378255b86b6519a4f0c17f/documentation/docs/guides/sessions/session-management.md
[go-compact]: https://github.com/block/goose/blob/51f875e6628623ab7a378255b86b6519a4f0c17f/documentation/docs/guides/sessions/smart-context-management.md
[go-desktop]: https://github.com/block/goose/blob/51f875e6628623ab7a378255b86b6519a4f0c17f/ui/desktop/package.json
[go-chat]: https://github.com/block/goose/blob/main/ui/desktop/src/components/ChatInput.tsx
[go-confirm]: https://github.com/block/goose/blob/main/ui/desktop/src/components/ToolCallConfirmation.tsx
[acp-turn]: https://agentclientprotocol.com/protocol/v1/prompt-turn
[acp-tool]: https://agentclientprotocol.com/protocol/v1/tool-calls
[oa-stream]: https://developers.openai.com/api/docs/guides/streaming-responses
[oa-call]: https://developers.openai.com/api/docs/guides/function-calling
[oa-reason]: https://developers.openai.com/api/docs/guides/reasoning
[oa-chat]: https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create
[an-stream]: https://platform.claude.com/docs/en/build-with-claude/streaming
[an-tool]: https://platform.claude.com/docs/en/agents-and-tools/tool-use/handle-tool-calls
[an-think]: https://platform.claude.com/docs/en/build-with-claude/thinking
[an-count]: https://platform.claude.com/docs/en/build-with-claude/token-counting
[cargo-workspaces]: https://doc.rust-lang.org/cargo/reference/workspaces.html
[tokio-mpsc]: https://docs.rs/tokio/latest/tokio/sync/mpsc/index.html
[tokio-cancel]: https://docs.rs/tokio-util/latest/tokio_util/sync/struct.CancellationToken.html
[tokio-child]: https://docs.rs/tokio/latest/tokio/process/struct.Child.html
[tokio-command]: https://docs.rs/tokio/latest/tokio/process/struct.Command.html
[unix-command]: https://doc.rust-lang.org/std/os/unix/process/trait.CommandExt.html
[posix-kill]: https://pubs.opengroup.org/onlinepubs/9799919799/functions/kill.html
[windows-jobs]: https://learn.microsoft.com/en-us/windows/win32/procthread/job-objects
[rust-file]: https://doc.rust-lang.org/std/fs/struct.File.html
[sqlite-atomic]: https://sqlite.org/atomiccommit.html