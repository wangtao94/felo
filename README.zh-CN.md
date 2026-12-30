<div align="center">

# felo

**极简、可嵌入、前端无关的 Rust Agent Harness 内核。**

*读作 `/ˈfɛloʊ/` — 源自 **fellow**（伙伴），一个克制、透明、完全由你掌控的智能伙伴。*

[![CI](https://github.com/wangtao94/felo/actions/workflows/ci.yml/badge.svg)](https://github.com/wangtao94/felo/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/felo.svg)](https://crates.io/crates/felo)
[![Rust Edition 2024](https://img.shields.io/badge/Rust-2024%20Edition-orange.svg)](https://doc.rust-lang.org/edition-guide/)
[![Zero Unsafe](https://img.shields.io/badge/unsafe-forbid-brightgreen.svg)](./crates/felo/src/lib.rs)
[![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0-blue.svg)](./LICENSE)

[English](./README.md) | 简体中文

</div>

---

<p align="center">
  <img src="./assets/demo.gif" alt="felo CLI 演示：代码检索、diff 审批预览、后台 Shell 任务、完成自动唤醒与日志读取" width="820" />
</p>

## 为什么做 `felo`？

现有的成熟 Agent 应用往往体积庞大、黑盒重重且与特定 CLI/IDE 深度绑定——小团队很难彻底掌控其源码，也难以把它的 Agent Loop 干净地嵌入到自己的产品中。

`felo` 选择相反的路线：

- **克制、可读、完全可控**：只保留现代 Agent 真正依赖的核心闭环与关键不变量，拒绝插件框架、反射 DI 和边角料。
- **可嵌入底座优先**：通过极薄门面 crate `felo` 直接嵌入你自己的服务端、TUI 或桌面端应用，完全无需依赖 CLI。
- **前端无关的纯数据协议**：`Command`、`Event` 与 `SessionSnapshot` 均为纯 JSON 可序列化结构，内核与 UI 彻底解耦。
- **全仓零 `unsafe`**：所有 crate 强制启用 `#![forbid(unsafe_code)]`，包括 Unix 进程组隔离与清理。
- **规格与决策透明**：完整产品规格、技术架构与 ADR 保存在 [`.compass/`](./.compass/INDEX.md)，每项关键取舍均有据可查。

## 架构分层

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/architecture-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="./assets/architecture-light.svg" />
    <img src="./assets/architecture-light.svg" alt="felo 架构图" width="900" />
  </picture>
</p>

`felo` 的 Cargo 工作区包含 6 个 crate，采用单向依赖：

```text
felo/
└── crates/
    ├── felo/           # 对外门面库，重导出 protocol、core 及可选的 tools 和 providers
    ├── felo-protocol/  # 纯数据契约（仅依赖 serde）：Command / Event / SessionSnapshot / OpaqueBlock
    ├── felo-core/      # 异步 Harness Actor、Turn 状态机、审批、上下文与 ModelProviderRouter
    ├── felo-providers/ # OpenAI Chat Completions 和 Anthropic Messages 的 HTTP/SSE 适配器
    ├── felo-tools/     # 6 个内置工具、规范化工作区路径边界、hashline 编辑与 Unix ShellExecutor
    └── felo-cli/       # 极薄参考组合根与终端客户端（二进制产物名为 felo）
```

| 层级 | 职责边界 |
| :--- | :--- |
| **`felo`** | 外部 Rust 项目的统一依赖入口，默认启用 `tools` 和 `providers` 特性。 |
| **`felo-protocol`** | 零运行时依赖、纯 JSON 友好消息契约，隔离引擎状态与任何前端或传输壳。 |
| **`felo-core`** | 多会话 `Harness` 句柄与私有 `HarnessActor`、单会话活动 Turn 状态机，以及 5 类薄能力边界（`ModelProvider`、`ToolProvider`、`ApprovalGate`、`SessionStore`、`ContextBuilder`）。 |
| **`felo-providers`** | 实现 `ModelProvider`，负责 OpenAI Chat Completions 和 Anthropic Messages 的 HTTP/SSE 传输与协议转换。 |
| **`felo-tools`** | 内置 `read`、`glob`、`grep`、`edit`、`write` 与前景 `shell`，通过依赖倒置与内核隔离。 |
| **`felo-cli`** | 极薄终端参考壳，既是开箱体验入口，也是外部嵌入的装配范例。 |

## 核心工程亮点

- **带水位原子快照订阅（`stream_epoch`）**：`Harness` 单点串行维护会话投影并原子返回 `(SessionSnapshot, EventReceiver)`；消费端仅应用同 `stream_epoch` 且 `event_seq > last_event_seq` 的事件，慢消费者失步或缓存淘汰时可无损重同步。
- **Hashline 编辑与乐观冲突检测**：`read` / `grep` 返回行号与短行哈希（`hashline`）。`edit` 在原子替换文件前校验文件级 SHA-256，检测到外部修改时拒绝覆盖并交由模型重读。校验与重命名之间仍存在并发覆盖窗口。
- **两阶段防竞态审批**：先以唯一 `ApprovalId` 向 `ApprovalGate` 注册等待者再发出 `Event::ApprovalRequested`，消除竞态；策略 `Deny` 不触达审批通道。
- **三阶段协作取消**：在流式输出、等待审批与前景 Shell 任意阶段均可干净取消，并为已入账工具调用补齐合法终结结果（`CancelledBeforeExecution` / `CancelledDuringExecution`）。
- **零 `unsafe` Unix 进程组清理**：前景 `shell` 借助 `rustix` 在独立进程组运行，超时或取消时优雅终止并按宽限升级强杀，同时对 `stdout`/`stderr` 施加有界截断。

## 作为 Rust 库嵌入

在 `Cargo.toml` 中加入以下依赖：

```toml
[dependencies]
felo = "0.3"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

以下示例流式输出单轮回复，并拒绝需要审批的请求。

```rust
use felo::core::{
    EventRecvError, Harness, InMemorySessionStore, InteractiveApprovalGate, StaticToolProvider,
    Tool,
};
use felo::protocol::{ApprovalDecision, Command, CommandId, Event};
use felo::providers::{OpenAiChatConfig, OpenAiChatProvider};
use felo::tools::{EditTool, GlobTool, GrepTool, ReadTool, ShellTool, WriteTool};
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let provider = Arc::new(OpenAiChatProvider::new(OpenAiChatConfig {
        api_key: std::env::var("OPENAI_API_KEY").ok(),
        base_url: "https://api.openai.com/v1".into(),
        ..Default::default()
    })?);

    let tools: [Arc<dyn Tool>; 6] = [
        Arc::new(ReadTool),
        Arc::new(GlobTool::new()),
        Arc::new(GrepTool::new()),
        Arc::new(EditTool),
        Arc::new(WriteTool),
        Arc::new(ShellTool::default()),
    ];

    let harness = Harness::builder(provider, Arc::new(InMemorySessionStore::new()))
        .tools(Arc::new(StaticToolProvider::from_tools(tools)))
        .approval_gate(Arc::new(InteractiveApprovalGate::new()))
        .system_prompt("先定位相关代码，再做最小修改并运行适当的验证。")
        .spawn(&tokio::runtime::Handle::current());

    let session = harness.create_session(".", OpenAiChatProvider::PROVIDER_NAME, "gpt-4o").await?;
    let (_snapshot, mut events) = harness.subscribe(&session.id).await?;

    harness
        .send(Command::Submit {
            command_id: CommandId::new("cmd-1"),
            session_id: session.id.clone(),
            mode: Default::default(),
            text: "列出当前工作区中的 crate。".into(),
        })
        .await?;

    loop {
        let pending_approval = match events.recv().await {
            Ok(envelope) => match envelope.payload {
                Event::TextDelta { delta, .. } => {
                    print!("{delta}");
                    None
                }
                Event::ApprovalRequested { request } => Some(request),
                Event::TurnFinished { .. } => break,
                _ => None,
            },
            Err(EventRecvError::Lagged(skipped)) => {
                eprintln!("错过 {skipped} 个事件，正在重新订阅。");
                let (snapshot, receiver) = harness.subscribe(&session.id).await?;
                events = receiver;
                if snapshot.active_turn.is_none() && snapshot.last_turn.is_some() {
                    break;
                }
                snapshot.pending_approval
            }
            Err(error) => return Err(error.into()),
        };

        if let Some(request) = pending_approval {
            harness
                .send(Command::ResolveApproval {
                    command_id: CommandId::new(format!("resolve-{}", request.approval_id)),
                    approval_id: request.approval_id,
                    decision: ApprovalDecision::Deny { reason: None },
                })
                .await?;
        }
    }

    harness.shutdown().await?;
    Ok(())
}
```

`tools` 和 `providers` 默认启用。若使用自定义工具和模型适配器，可关闭默认特性，也可通过 Cargo 的 `features` 列表单独启用其中一项。

```toml
felo = { version = "0.3", default-features = false }
```

## 快速开始（CLI）

### 环境要求
- 支持 **Rust Edition 2024** 的工具链（`rustup update stable`）
- 兼容 OpenAI Chat Completions 或 Anthropic Messages 协议的模型端点，以及端点要求的 API 密钥

### 从源码运行

```bash
git clone https://github.com/wangtao94/felo.git
cd felo

export OPENAI_API_KEY="your-api-key"
export OPENAI_MODEL="gpt-4o"
# 可选：自定义兼容端点
# export OPENAI_BASE_URL="https://api.openai.com/v1"

# 交互模式（输入 /exit 或 /quit 退出）
cargo run --package felo-cli --bin felo -- --workspace .

# 单轮模式
cargo run --package felo-cli --bin felo -- --workspace . --prompt "总结这个仓库的架构分层"
```

使用 `--provider openai_chat`（默认值，别名为 `openai`）或 `--provider anthropic` 选择协议。OpenAI Chat Completions 使用 `OPENAI_MODEL` 和 `OPENAI_API_KEY`，Anthropic Messages 使用 `ANTHROPIC_MODEL` 和 `ANTHROPIC_API_KEY`。可通过 `OPENAI_BASE_URL`、`ANTHROPIC_BASE_URL` 或 `--base-url` 指定端点。

默认使用内存 SQLite。传入 `--persist` 可将会话保存到平台本地数据目录下的 `sessions.db`。若通过 `--db PATH` 或 `FELO_DB_PATH` 自定义数据库，列出或恢复会话时也需使用同一路径。

```bash
# 保存 Anthropic 会话，并为可识别的模型启用思考
export ANTHROPIC_API_KEY="your-api-key"
export ANTHROPIC_MODEL="claude-sonnet-4-6"
cargo run -p felo-cli -- --provider anthropic --thinking auto --persist

# 列出已保存的会话，再把所选会话的 ID 赋给 SESSION_ID
cargo run -p felo-cli -- --list-sessions
cargo run -p felo-cli -- --session "$SESSION_ID"

# 恢复时切换协议和模型
cargo run -p felo-cli -- --session "$SESSION_ID" --provider openai --model gpt-4o
```

恢复时默认沿用已保存的工作区、协议和模型。Anthropic 可通过 `--thinking adaptive` 或 `--thinking BUDGET_TOKENS` 显式指定思考模式，并用 `--max-tokens N` 设置输出上限。CLI 会加载平台配置目录中的 `AGENTS.md`（若存在），也可用 `--global-instructions PATH` 或 `FELO_GLOBAL_INSTRUCTIONS` 指定其他文件。使用 `felo --help` 查看完整参数与环境变量。

## 路线图

详细里程碑边界与出口验收标准见 [`.compass/spec/roadmap.md`](./.compass/spec/roadmap.md)。

- [x] **v0.1 (M0)** — 内核最小闭环、6 个内置工具、审批与取消、OpenAI Chat Completions、可嵌入 `felo` 库与 CLI
- [x] **v0.2 (M1)** — SQLite WAL 崩溃恢复（`InterruptedUnknown` 禁重放）、Anthropic Messages、两层项目指令、思考与 Token 统计、CLI 会话恢复与模型切换
- [x] **v0.3 (M2)** — 会话输入调度（`followup` / `steer` / `interrupt`）与受管后台任务（非阻塞 Shell、双文件滚动有界日志、独立停止与完成自动唤醒）
- [ ] **v0.4 (M3)** — 交互前端闭环（`felo-app`）：带水位订阅、delta 合批、内联审批、输入队列与后台任务视图
- [ ] **v0.5 (M4)** — 上下文工程与日常自举：上下文压缩、渐进式指令 `.md` 加载、Skills（`SKILL.md`）、只读工具并行与窄范围会话级授权
- [ ] **v1.0 (M5)** — 开放生态与跨平台：可选 MCP 客户端、ACP（Agent Client Protocol）桥接、Windows Job Object 进程清理与预编译发行包
- [ ] **远景探索** — A2A（Agent2Agent）协议与多 Agent 委派

## 设计与架构文档

- [文档总索引](./.compass/INDEX.md)
- [产品定义（Product Spec）](./.compass/spec/product.md)
- [技术架构（Architecture Spec）](./.compass/spec/architecture.md)
- [ADR-0001：静态核心 Loop 与薄边界](./.compass/adr/0001-static-core-loop.md)
- [ADR-0002：进程内事件与前端桥接](./.compass/adr/0002-in-process-events-and-ui-bridge.md)
- [ADR-0003：SQLite 意图先落盘持久化](./.compass/adr/0003-sqlite-intent-first-persistence.md)

## 许可证

本项目采用 **MIT + NO CLAUDE License (MITNC-1.0)** 许可协议，详见 [LICENSE](./LICENSE)。
