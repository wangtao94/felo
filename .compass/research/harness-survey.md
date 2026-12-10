## 1. 核心结论与摘要

- **`felo` V1 以一次完整的编码回合为交付单位。** 用户选定工作区并提交任务，Agent 能定位代码、读取文件、提出可预览的修改、等待审批、执行修改、运行验证并交代结果。同一条链路要覆盖拒绝、停止、工具失败、重启后继续和上下文压缩。 [Codex App Server][codex-app] · [Claude Code 工作原理][claude-loop] · [How Pi Works][pi-loop]
- **采用内置核心循环，借鉴 `dsh` 的能力边界。** 将模型调用、工具、审批、持久化和 UI 投影做成职责清晰的 Rust 模块，固定由桌面应用装配。V1 延后 Cordis 式动态插件树、跨进程协议、PTY 和运行时可替换存储。 [dsh 架构][dsh-arch] · [dsh 能力接口][dsh-seams] · [Zed ThreadEvent][zed-thread] · [Codex Harness][codex-arch]
- **把停止、拒绝和恢复定义成三种独立的产品行为。** 拒绝回传对应工具调用的结果和可选理由，停止结束本轮并清理资源，恢复打开已提交的会话记录。崩溃时已经开始但没有结果的修改或命令标为结果未知，恢复流程禁止自动重放。 [Codex 审批协议][codex-item] · [OpenCode 执行协调器][oc-run] · [dsh Agent Loop][dsh-agent]
- **推荐进程内强类型事件、本地 JSONL、OpenAI Responses 与 Anthropic Messages。** Tokio 后端拥有执行状态，GPUI 消费带序号的事件投影。模型上下文可压缩，用户历史保持可读。Provider 自己封装工具配对和 reasoning / thinking 续传数据。 [Zed GPUI Tokio 桥接][zed-bridge] · [Pi 会话格式][pi-session] · [OpenAI Reasoning][oa-reason] · [Anthropic Thinking][an-think]

调研依据为截至 2026-11-26 查阅的一手文档、公开仓库及源码。`dsh` 结论锚定官方默认分支 `master` 的 `4b399c39a6d1479cd84ca591b4d7c88e24d38a96`。OpenCode 的实现与桌面栈取自所查 `dev` 快照。比较依据是文档与源码，尚未安装运行各产品，也未实测性能、平台兼容性或故障恢复。

## 2. 现代代表性产品横向对比表

| 产品 / 技术栈 | 核心 Loop 与事件 | 代表性最小工具 | 审批 | 持久化与上下文 | 架构特色 |
|---|---|---|---|---|---|
| **Zed Agent** · Rust / GPUI | 内置 `ThreadEvent` 区分正文、thinking、工具、授权、压缩和停止。外部 Agent 通过 ACP 接入 | `read_file`、`find_path`、`grep`、`list_directory`、`edit_file`、`terminal` | 工具及输入规则支持 allow / deny / confirm，工具卡内可允许或拒绝一次 | `threads.db`，部分线程数据用 zstd 编码。支持自动和手动压缩、历史恢复 | 原生 Agent Panel 将消息、工具、diff、审批连在同一条时间线。 [Agent Panel][zed-panel] · [Tools][zed-tools] · [Permissions][zed-perm] · [ThreadEvent][zed-thread] · [数据库][zed-db] |
| **OpenAI Codex CLI** · Rust / TUI | App Server 的 JSON-RPC 区分 Thread、Turn、Item，提供条目流、`turn/interrupt` 和 `thread/resume` | Shell 覆盖读取、检索和验证，`apply_patch` 支持文件增改删 | 命令与文件审批分开，支持一次、会话级、`Decline` 和 `Cancel` | 本地 JSONL rollout，可配置自动压缩阈值，有摘要压缩实现 | 同一内置 Harness 服务多个界面，有明确的回合与条目生命周期。 [Harness][codex-arch] · [App Server][codex-app] · [审批][codex-item] · [Patch][codex-patch] · [Rollout][codex-rollout] · [配置][codex-config] |
| **Claude Code** · CLI / TUI，内部实现语言与 UI 框架未核实 | 官方描述收集上下文、行动和验证。`Esc` 可中断，CLI 有 `stream-json` 及可选部分消息 | `Read`、`Edit`、`Write`、`Bash`。文档列出 `Glob` / `Grep`，注明 macOS、Linux、WSL 默认不提供这两个独立工具 | Ask / Allow / Deny，授权保存范围随动作而异，多数单次决定可附注释 | 明文 JSONL，恢复、分叉、自动与手动压缩，另有文件检查点 | 停止、重新打开会话、文件回退是独立交互。 [工作原理][claude-loop] · [CLI][claude-cli] · [Tools][claude-tools] · [Permissions][claude-perm] · [交互模式][claude-interactive] |
| **OpenCode** · TypeScript / OpenTUI + Solid，所查 `dev` 桌面包为 Electron + Solid | 服务端会话命令和事件。协调器区分接受中断与清理完毕，API 区分易失事件流和实验性持久日志 | `read`、`glob`、`grep`、`edit`、`write`、Shell，支持的 GPT 模型可用 `patch` | `allow` / `ask` / `deny`。回复 `once` / `always` / `reject`，`always` 保存项目规则，拒绝可附反馈 | SQLite 会话、消息与内容分片，压缩用摘要和近期原文，另有溢出与后台摘要路径 | 同一会话可由不同客户端驱动，适合比较订阅、恢复和投影。 [CLI 包][oc-cli] · [桌面包][oc-desktop] · [API][oc-api] · [执行协调器][oc-run] · [Tools][oc-tools] · [权限][oc-perm] · [会话表][oc-sql] · [压缩][oc-compact] |
| **Pi** · TypeScript / TUI，同进程 SDK 与子进程 RPC | 流式消息和工具生命周期，经 `AbortSignal` 取消。JSONL RPC 区分低层 `agent_end` 与完全稳定的 `agent_settled` | 编码工具工厂为 `read`、`bash`、`edit`、`write`，另有 `grep`、`find`、`ls` | 默认可直接执行，扩展可拦截 `tool_call`、请求确认并返回 `reason` | JSONL 树形会话，摘要记录关联保留边界，原始记录可查阅 | 内置循环小而明确，扩展可接入工具、策略、Provider 和 UI。 [How Pi Works][pi-loop] · [Loop][pi-agent] · [RPC][pi-rpc] · [工具][pi-tools] · [Security][pi-security] · [Extensions][pi-ext] · [会话格式][pi-session] |
| **Goose** · Rust 核心 / CLI，Electron + React 桌面端 | 内置循环组织 Provider 请求与工具回传，`goose acp` 通过 stdio 服务外部客户端 | 默认 Developer 扩展含 `shell`、`write`、精确替换 `edit` 和 `tree`，可经 Shell 检索 | Autonomous、Manual、Smart 等模式，支持细粒度工具权限。查证文档标注默认 Autonomous | SQLite 供桌面与 CLI 互开会话，支持阈值触发和手动压缩 | 独立桌面交互参照，内联工具确认展示工具参数。 [架构][go-arch] · [桌面包][go-desktop] · [工具][go-tools] · [权限][go-perm] · [会话][go-session] · [压缩][go-compact] |
| **`dsh` / DeepSeek Harness** · TypeScript / Node Host，React Web，Electron 桌面 | Cordis 插件组合，默认 `dsh-agent-loop` 管回合与步骤。Web 普通调用走 HTTP，流走复用 WS。SDK 另有 stdio JSON-RPC | 基础组合有 `read`、`write`、`edit`、`glob`、`grep`、`bash` 或 `pwsh`。另有可选 PTY 能力 | sandbox 与审批策略分开，`ctx.approval` 单次授权，`ask` / `never` 会话策略，无法取得授权时拒绝 | 标准组合默认 JSONL 后端，通常用 zstd。可切换 SQLite；有上下文投影、自动摘要、工具结果裁剪和溢出恢复 | Agent Loop、工具、存储、Host 与客户端能力均通过插件服务组合。 [仓库][dsh-repo] · [架构][dsh-arch] · [Web Gateway][dsh-gateway] · [SDK 协议][dsh-sdk] · [基础组合][dsh-base] · [工具目录][dsh-tools] · [审批][dsh-approval] · [JSONL][dsh-jsonl] · [SQLite][dsh-sql] · [压缩][dsh-compact] |

## 3. `dsh`（DeepSeek Harness）专项分析与架构范式对照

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

## 4. 产品架构维度调研与启示

### 4.1 用户心智模型

**已核实事实。** Codex 的 Thread / Turn / Item 区分持久会话、一次用户发起的工作和可独立更新的条目。`dsh` 为 Workspace 保存稳定 ID、规范路径和会话成员关系，并在 Turn 内划分模型 Step。Claude Code 会话与工作目录关联。Zed 将线程历史按项目组织。 [Codex App Server][codex-app] · [dsh Workspace][dsh-workspace] · [dsh 架构][dsh-arch] · [Claude Code 工作原理][claude-loop] · [Zed Agent Panel][zed-panel]

| `felo` 对象 | 用户看到或控制的含义 |
|---|---|
| **Workspace** | 用户选定的本地目录，决定工具默认作用范围及项目指令。目录不可用时，仍可查看历史，重新运行前先确认工作目录。 |
| **Session** | 可重新打开的一段对话，绑定工作区和 Provider / 模型。包含消息、工具结果、审批记录与压缩标记。 |
| **Turn** | 一次提交发起的一轮工作，可能包含多次模型请求。用户能知道它在生成、等待确认、执行、压缩、停止还是已结束。 |
| **Item** | 消息流中可单独更新的一项，例如回复、工具调用、压缩条目或错误。工具卡随执行更新，用户能追踪该动作的结果。 |
| **Approval** | 针对某个工具 Item 和具体参数的决定。用户看到将执行什么、影响哪里、授权覆盖多久。 |

### 4.2 主链路、异常链路和界面

**已核实事实。** Zed 的 GPUI 列表呈现增量消息、可折叠工具和内联审批。Goose 独立桌面端也把工具确认置于消息区，输入区有停止操作。Claude Code 不少单次审批可附注释，OpenCode 的拒绝回复可附反馈，Codex 将继续本轮的 `Decline` 和终止本轮的 `Cancel` 分开。ACP 同样有工具状态、权限请求和取消约定。 [Zed ThreadView][zed-view] · [Goose ChatInput][go-chat] · [Goose 工具确认][go-confirm] · [Claude Code Permissions][claude-perm] · [OpenCode Permissions][oc-perm] · [Codex 审批协议][codex-item] · [ACP Tool Calls][acp-tool]

| 路径 | `felo` V1 交互建议 |
|---|---|
| **定位 → 修改 → 验证** | 自动运行允许的工作区读取与检索。工具卡展示路径、修改 diff 或命令与 `cwd`。审批后卡片依次更新执行状态、输出和结果。最终答复能联系到实际变更和验证命令。 |
| **允许一次 / 会话级** | 允许一次为默认按钮。会话级授权仅覆盖卡片明示的同一文件，或同 `cwd` 的完整命令。应用重开时临时授权清空。审批中的参数变化需要重新确认。 |
| **拒绝并附理由** | 同一张卡可直接拒绝，理由可选。卡片保留决定，后端把拒绝和理由配对成工具结果，让模型继续选择其他办法。 |
| **停止** | 输入区立即显示“正在停止”，禁用本轮审批和重复发送。已完成结果继续可见，正在执行的调用显示最终清理状态。清理后恢复发送并保留草稿。 |
| **失败或崩溃恢复** | 区分工具失败、模型错误和回合中断。重开恢复历史和已确定结果；已取得执行权但无结果的动作标为结果未知。用户核对工作区后可提交下一轮。 |
| **感知上下文压缩** | 显示预计窗口占用和压缩中状态。完成后插入可展开的摘要条目。历史仍可浏览。压缩失败时保留原上下文并显示原因，提供手动压缩入口。 |

最小窗口由工作区与会话入口、可滚动消息流、内联工具和审批卡、底部输入与停止构成。用户在底部时随新内容滚动，向上查阅时保持阅读位置。默认展开待审批卡，常规输出与推理摘要按需展开。 [设计参照：Zed Agent Panel][zed-panel] · [Zed ThreadView][zed-view] · [Goose 工具确认][go-confirm]

### 4.3 上下文体验与 V1 范围

**已核实事实。** Pi 显示窗口使用情况，以 `contextWindow - reserveTokens` 触发压缩，并保存摘要和保留边界。Goose 文档给出的默认触发值为窗口的 80% 与 225,000 token 取较小者。Zed、Claude Code、`dsh` 都提供自动与手动压缩路径。Codex、Zed 和 OpenCode 支持 `AGENTS.md`；OpenCode 支持同目录 `CLAUDE.md` 回退，Claude Code 也在文档列出的条件下支持 `AGENTS.md`。 [Pi Sessions][pi-sessions] · [Pi Compaction][pi-compact] · [Goose 压缩][go-compact] · [Zed Agent Panel][zed-panel] · [Claude Code 工作原理][claude-loop] · [dsh Compaction][dsh-compact] · [Codex AGENTS.md][codex-agents] · [Zed Instructions][zed-rules] · [OpenCode Instructions][oc-rules] · [Claude Code Memory][claude-memory]

| 产品范围 | V1 必做 | 延后 / 不纳入 |
|---|---|---|
| **编码任务** | 单 Agent、单活动回合，读取、定位、修改、验证、报告；确认、拒绝、停止、继续 | 排队发送、steering、工具并行、后台任务、多 Agent 编排 |
| **工具与权限** | 分页读取、查路径、搜内容、精确替换、新建文件、一次性 Shell；diff 预览、本轮与会话级审批 | 多文件 Patch、文件检查点、交互 PTY、终端模拟器、自动风险审批、持久规则编辑器。OS sandbox 是否纳入首发取决于工作区信任承诺 |
| **会话与上下文** | 本地历史、重开会话、项目根 `AGENTS.md`，缺失时回退 `CLAUDE.md`；窗口估计、摘要与近期完整交互、手动压缩 | 历史分叉、SQLite 索引、子目录动态指令、后台压缩、云同步 |
| **模型与桌面** | OpenAI Responses 与 Anthropic Messages；单窗口 GPUI、本地设置、工具卡与审批 | Chat Completions 网关兼容、跨 Provider 续传、多窗口、编辑器、外部 ACP / RPC、MCP 全家桶和插件市场 |

**产品验收场景。** 让 Agent 在一个 Rust 项目中定位并修改一处行为，再执行 `cargo test`。用户能检查 diff、批准并看到真实退出结果。分别验证拒绝理由回到模型、流式与审批中可停止、Shell 停止后清理、崩溃后未知结果可见且无自动重跑、压缩后项目规则与近期结果仍生效。

## 5. 技术架构维度调研与启示

### 5.1 Crate 与模块分层

**已核实事实。** Codex 将执行循环放在共享 Harness 并对客户端公开协议；Pi 有进程内 SDK 与外部 RPC；`dsh` 用显式的能力服务边界隔开定义、实现和调用方。Cargo workspace 支持多个 package 共享构建目录与锁文件。 [Codex Harness][codex-arch] · [Pi RPC][pi-rpc] · [dsh Capability Seams][dsh-seams] · [Cargo Workspaces][cargo-workspaces]

**`felo` 设计建议。**

| 建议边界 | 职责与依赖 |
|---|---|
| `felo-core` | 会话与回合类型、命令事件契约、Loop、权限决策、上下文构造。`provider`、`tools`、`store` 先在 crate 内按模块实现。核心不依赖 GPUI，测试可用确定性的 model stream 与工具替身。 |
| `felo-app` | 持有 Tokio runtime，创建 `felo-core` 实例及工作区配置，装配 GPUI 窗口、事件消费和生命周期。GPUI Entity 始终由前端持有。 |
| 后续拆分条件 | 出现第二个宿主、独立存储后端或 Provider 构建依赖膨胀时，再为确实独立演进的部分拆 crate。Transport 需要跨进程时，可由现有命令与事件映射。 |

### 5.2 Loop、取消与强类型事件

**已核实事实。** Codex 的开始、增量和完成通知支撑条目投影，`turn/interrupt` 请求与终态分开。OpenCode 的中断成功可早于清理完毕。Pi 区分低层运行结束与 Agent 稳定。`dsh` 区分已提交事件与运行态，失败时补齐结果。 [Codex App Server][codex-app] · [OpenCode 执行协调器][oc-run] · [Pi Agent Loop][pi-agent] · [Pi RPC][pi-rpc] · [dsh Agent Loop][dsh-agent]

**`felo` 设计建议。**

```text
Idle → Preparing → [Compacting] → Streaming
Streaming → 校验完整工具调用 → [AwaitingApproval] → RunningTool
拒绝、工具成功或工具失败 → 提交配对的工具结果 → Preparing
模型正常结束且无待处理调用 → Completed
活动阶段 → Cancelling → 完成清理与结算 → Cancelled
不可恢复错误 → 完成清理与结算 → Failed
```

- `Command` 至少有 `Submit`、`Cancel`、`ResolveApproval`、`OpenSession`、`Compact`。请求有 `command_id`，取消和审批绑定 `turn_id`，决定绑定 `approval_id` 与发起时的参数版本。命令接收回执和回合终态分别表达。
- `Event` 包含 `session_id`、`turn_id`、必要的 `item_id`，以及 `stream_epoch` 和单调 `event_seq`。序号在合并可合并增量后按发布顺序分配。持久日志另有跨重启的 `record_seq`。新订阅获取带水位的快照并衔接后续事件，丢订阅时用快照重建，迟到的审批和旧 epoch 被拒绝。
- 单会话只有一个活动回合，首版串行执行工具。每个已接纳回合至多一个终态。模型批量提出工具时，后端在取消、失败或拒绝后为已纳入历史的调用补齐合法结果，或舍弃未提交的半截响应，避免下一次请求携带断裂的配对。 [设计参照：Codex App Server][codex-app] · [ACP Prompt Turn][acp-turn] · [dsh Agent Loop][dsh-agent] · [Anthropic Handle Tool Calls][an-tool]

### 5.3 Tokio ↔ GPUI、背压与渲染

**已核实事实。** Zed 的 `gpui_tokio` 将 `Send` future 提交给 Tokio，再包装为 GPUI `Task`；包装任务丢弃时 abort Tokio 任务。GPUI 的异步上下文支持前景任务与 Entity 更新，背景执行器接收 `Send` future。GPUI `ListState` 支持可视测量和带滚动锚点的重新测量。Tokio 有界 `mpsc` 提供背压，`CancellationToken` 提供协作取消。 [Zed Tokio 桥接][zed-bridge] · [GPUI Async Context][gpui-async] · [GPUI List][gpui-list] · [Tokio mpsc][tokio-mpsc] · [CancellationToken][tokio-cancel]

**`felo` 设计建议。** Tokio 负责 HTTP 流、工具 I/O、日志提交和回合状态。GPUI 前景任务收取事件并更新 Entity，适合异步且满足 `Send` 的计算可在背景执行器完成。一个 UI 订阅的生命周期独立于回合，关窗或切换视图时可以结束订阅，应用退出经后端取消和等待清理。

正文增量按 `item_id` 合并，再有限批量进入 GPUI。工具日志只保留有界预览。需要精确顺序的审批、完成与错误事件保持顺序，取消控制使用不依赖渲染队列容量的路径。订阅端长期追不上时，结束该订阅并从最新快照重同步，审批状态和终态可从权威状态重建。GPUI 使用按条目渲染的列表，刷新时只更新活动条目，渲染批次和 Markdown 解析粒度由长回复原型实测决定。

### 5.4 最小工具与子进程生命周期

**已核实事实。** Claude Code 和 OpenCode 提供精确替换，Codex `apply_patch` 能承载多文件变更。OpenCode 和 Pi 的读取或截断实现限制字节与行数，Codex 有带原始大小提示的截断。Tokio 默认允许丢弃 `Child` 后进程继续，`kill_on_drop` 可以作用于所持有的 child。POSIX `kill` 支持按进程组发信号。Windows Job Object 可按对象管理进程集合并在最后一个句柄关闭时配置终止，具体覆盖受进程关联及 breakaway 规则约束。 [Claude Code Tools][claude-tools] · [OpenCode Tools][oc-tools] · [Codex Patch][codex-patch] · [Pi 截断][pi-truncate] · [Codex 截断][codex-truncate] · [Tokio Child][tokio-child] · [Tokio Command][tokio-command] · [POSIX kill][posix-kill] · [Windows Job Objects][windows-jobs]

| 技术点 | `felo` V1 契约与取舍 |
|---|---|
| **读取与检索** | `read_file(path, start_line, max_lines)` 返回带行号文本和分页位置。`list_paths`、`search_text` 返回有限路径或含行号的短预览。校验工作区路径，分别限制耗时、命中数和结果字节。 |
| **文件修改** | `replace_text(path, old, new)` 要求唯一匹配；`write_file` 默认仅创建新文件。由后端生成待审批的 diff，执行前复核目标路径和预览对应的文件版本。采用同目录临时文件及受控替换时明确平台语义。单文件提交与取消发生竞争时，先确定写入结果，再发终态。 |
| **命令接口** | `run_shell(command, cwd, timeout)` 为一次性、非交互命令。记录退出码、超时、取消、启动或清理失败；同时 drain stdout / stderr，经有界缓冲保留头尾及截断提示。Shell 的输入规则和权限提示无法约束任意子进程读写，是否支持不可信工作区取决于运行时隔离。 [Codex 审批与安全][codex-security] · [Claude Code Permissions][claude-perm] |
| **Unix 取消** | launch 时设独立进程组，持有子进程和组标识。停止或超时时向组发终止信号，短宽限后升级，回收直接 child，并给读取管道的收尾设时限。进程组能覆盖仍在组中的后代；自行脱离进程组或应用骤停的情况要按首发平台另测，产品承诺据此限定。 [Unix CommandExt][unix-command] · [POSIX kill][posix-kill] · [Tokio Child][tokio-child] |
| **Windows 取消** | 若 Windows 首发，纳入 Job Object 的创建、进程关联、终止和回收验证，并测试启动到加入 Job 之间的竞态与允许 breakaway 的情形。`kill_on_drop` 作为直接子进程兜底。 [Windows Job Objects][windows-jobs] · [Tokio Command][tokio-command] |

### 5.5 JSONL 持久化、恢复不变量与压缩

**已核实事实。** Codex、Claude Code 与 Pi 使用 JSONL 保存不同粒度的历史；Zed、OpenCode 和 Goose 有 SQLite 存储。`dsh` 的 JSONL 后端显式维护写者租约和撕裂尾部修复，Loop 对未知副作用写入合成工具结果。Rust `File` 提供显式 `sync_data` / `sync_all`。SQLite 提供事务原子提交，具有自己的平台与存储假设。 [Codex Rollout][codex-rollout] · [Claude Code 工作原理][claude-loop] · [Pi 格式][pi-session] · [Zed 数据库][zed-db] · [OpenCode 会话表][oc-sql] · [Goose 会话][go-session] · [dsh JSONL][dsh-jsonl] · [dsh JSONL 写入实现][dsh-storage] · [Rust File][rust-file] · [SQLite Atomic Commit][sqlite-atomic]

**`felo` 设计建议。** 每会话一个带 `schema_version` 的 JSONL，写者串行追加，显式阻止另一应用实例成为同一会话的写者。持久化消息、完整调用、审批决定、执行意图、结果、终态和压缩记录。连续正文 token 和 Shell 输出不进入权威日志，只提交有界内容与必要边界。文件系统落盘错误要能传回 Loop 和 UI。

| 不变量 | 恢复规则 |
|---|---|
| **持久顺序可验证** | 恢复时验证版本及 `record_seq`。持写者锁识别并修复可确认的未完成尾记录。序号断裂、完整记录损坏或未来版本应报错并保留原始数据。 |
| **副作用前有持久记录** | 在进程启动或文件提交前，先确认相应调用、决定与执行意图落盘。根据承诺选择同步边界。首次生成会话文件时也要明确目标平台的目录项持久化条件。 |
| **恢复不自动重放** | 已有结果直接恢复。存在执行意图但无结果的调用记为结果未知；无执行意图的待决调用结算为未执行。补写与调用 ID 配对的恢复结果，关闭未结束回合。 |
| **上下文与历史独立** | 请求前计算模型预算，计入项目指令、工具 schema、历史、本轮结果和输出预留。只有完整且有效的摘要记录才切换上下文，保留近期完整交互和工具配对。摘要失败保留旧上下文，允许用户重试。 |

以 `sync` 边界做故障注入验收，覆盖审批后但执行前、工具产生副作用后但结果写入前、写入最后一行时及摘要生成过程中崩溃。同步策略对延迟的影响待实测。会话出现事务式多写者、复杂索引或跨对象查询需求时可重新评估 SQLite。 [设计参照：dsh Agent Loop][dsh-agent] · [Pi Compaction][pi-compact] · [OpenCode 压缩源码][oc-compact] · [Rust File][rust-file] · [SQLite Atomic Commit][sqlite-atomic]

### 5.6 Provider 协议适配器隔离

**已核实事实。**

| 协议 | 流式文本 / 完成 | 工具与续传 |
|---|---|---|
| **OpenAI Responses** | 语义事件如 `response.output_text.delta`，以响应级完成、失败或不完整状态结算 | 按 item 汇聚 `function_call` 参数，结果经 `function_call_output.call_id` 回传。reasoning item 独立，按模型及存储模式保留所需 item 或加密内容，也可用 `previous_response_id` 续接。可见摘要受能力与配置影响。 [Streaming][oa-stream] · [Function Calling][oa-call] · [Reasoning][oa-reason] |
| **OpenAI Chat Completions** | `choices[].delta.content`、`finish_reason`。可请求流末尾 usage | 按工具调用 `index` 聚合 `delta.tool_calls`，assistant 历史保留 `tool_calls`，结果经 `role: "tool"` 与 `tool_call_id` 回传。官方结构提供 reasoning token 用量，续传接口与 Responses 的独立 reasoning item 有别。 [Chat Completions][oa-chat] · [Function Calling][oa-call] |
| **Anthropic Messages** | `message_start`、带 index 的 `content_block_*`、`message_delta`、`message_stop`。`message_delta.usage` 为累计值 | 聚合 `tool_use` 的输入分片。紧随其后的 `user` 消息先放 `tool_result`，按 `tool_use_id` 配对并可设置 `is_error`。工具续轮按原顺序完整保留相应 thinking block、signature 和适用的 `redacted_thinking`。 [Streaming][an-stream] · [Handle Tool Calls][an-tool] · [Thinking][an-think] |

**`felo` 设计建议。** 对 Loop 暴露正文增量、完整工具请求、完成原因、用量和可选的可见摘要。适配器拥有响应项或消息块的原始顺序和关联 ID，用带 Provider 与版本的封装保存同一会话继续请求所需的数据。UI 和摘要只消费可显示内容。收到完整调用后再验证 JSON schema 和审批，半截分片不能触发工具。压缩只在可切分的交互边界进行，保持近期工具与 Provider 续传块完整。

首版为两个原生 Provider 建立流式夹具，覆盖交错分片、多工具配对、拒绝、断流、中断、usage 和重开后的续传。上下文估计和实报用量分开显示；有需要可接 Anthropic `messages/count_tokens`，其输入包括工具及系统提示。Codex 的用量更新可以作为 UI 消息粒度参考。 [Anthropic Token Counting][an-count] · [Codex App Server][codex-app]

## 6. 待拍板的关键决策清单

### 产品定义决策

| 决策 | 推荐默认项 | 影响 |
|---|---|---|
| **首发平台及工作区信任范围** | 先确定一个主力 OS，面向可信本地工作区，审批卡直接显示 Shell 的宿主执行条件 | 如果首发面向不可信项目，OS sandbox、环境继承与进程隔离进入必做。 |
| **用户授权的记忆范围** | 允许一次默认；同文件或同 `cwd` 完整命令可选会话级授权；拒绝可附理由 | 决定操作摩擦、作用范围的可解释性和重启后的行为。 |
| **会话恢复承诺** | 能继续对话和核对历史，崩溃时未知结果清晰可见；文件保留已经完成的改动 | 决定 UI 文案、验收流程，以及是否需要额外实现检查点或回滚。 |

### 技术架构决策

| 决策 | 推荐默认项 | 需要实证的事项 |
|---|---|---|
| **模块装配和协议** | `felo-core` + `felo-app`，静态装配、同进程命令和事件、带水位快照 | 用慢 UI 和重新订阅夹具验证事件积压、状态可重建及取消响应。 |
| **进程回收与落盘等级** | 依据首发平台实现进程集合清理；JSONL 单写者，执行意图和最终结果明确落盘 | 实测超时、父应用退出、子孙进程及撕裂尾部。决定正常退出、崩溃和断电分别保证到什么程度。 |
| **Provider 与压缩预算** | Responses + Messages，按模型预留输出与摘要空间，自动检查加手动入口 | 确定首批实测模型、工具调用能力和保留尾部预算；测真实长会话与压缩失败后的可用性。 |

## 7. 参考来源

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