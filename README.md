<div align="center">

# felo

**A minimal, embeddable, UI-agnostic Agent Harness in Rust.**

*Pronounced `/ˈfɛloʊ/` — from **fellow**, a calm, transparent agent companion you actually own.*

[![CI](https://github.com/wangtao94/felo/actions/workflows/ci.yml/badge.svg)](https://github.com/wangtao94/felo/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/felo.svg)](https://crates.io/crates/felo)
[![Rust Edition 2024](https://img.shields.io/badge/Rust-2024%20Edition-orange.svg)](https://doc.rust-lang.org/edition-guide/)
[![Zero Unsafe](https://img.shields.io/badge/unsafe-forbid-brightgreen.svg)](./crates/felo/src/lib.rs)
[![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0-blue.svg)](./LICENSE)

English | [简体中文](./README.zh-CN.md)

</div>

---

<p align="center">
  <img src="./assets/demo.gif" alt="felo CLI demo: inspect code, diff approval, background shell task, completion wakeup, and task output" width="820" />
</p>

## Why `felo`?

Most mature AI agents are large, opaque, and tightly coupled to a specific CLI or IDE—making it difficult for small teams to understand every line of code or embed the agent loop into their own products.

`felo` takes the opposite approach:

- **Minimal & Readable**: Only the core loop, tools, and invariants that modern agents actually rely on—no plugin frameworks, reflection DI, or bloat.
- **Embeddable First**: Use `felo` directly as a Rust library (`crates/felo`) inside your own server, TUI, or desktop app, without touching CLI code.
- **UI-Agnostic Protocol**: Pure JSON-serializable `Command`, `Event`, and `SessionSnapshot` contracts decouple the engine from any frontend.
- **Zero `unsafe` Everywhere**: Every crate in the workspace enforces `#![forbid(unsafe_code)]`, including Unix process-group lifecycle management.
- **Architecture as Documentation**: Specs and ADRs live in [`.compass/`](./.compass/INDEX.md), making every trade-off explicit and auditable.

## Architecture

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/architecture-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="./assets/architecture-light.svg" />
    <img src="./assets/architecture-light.svg" alt="felo architecture diagram" width="900" />
  </picture>
</p>

`felo` is structured as a unidirectional Cargo workspace:

```text
felo/
└── crates/
    ├── felo/           # Public facade for protocol, core, and optional tools and providers
    ├── felo-protocol/  # Pure data contracts (serde only): Command / Event / SessionSnapshot / OpaqueBlock
    ├── felo-core/      # Async Harness actor, Turn state machine, approvals, context, ModelProviderRouter
    ├── felo-providers/ # OpenAI Chat Completions and Anthropic Messages HTTP/SSE adapters
    ├── felo-tools/     # 6 built-in tools, canonical workspace boundaries, hashline edit, Unix ShellExecutor
    └── felo-cli/       # Thin reference composition root & terminal runner (`felo` binary)
```

| Layer | Responsibility |
| :--- | :--- |
| **`felo`** | Single-dependency entry point for external Rust apps with `tools` and `providers` enabled by default. |
| **`felo-protocol`** | Zero-runtime-dependency, JSON-friendly messages separating UI/transport from engine state. |
| **`felo-core`** | Multi-session `Harness` handle and private `HarnessActor`, single-active-turn state machine, 5 thin capability traits (`ModelProvider`, `ToolProvider`, `ApprovalGate`, `SessionStore`, `ContextBuilder`). |
| **`felo-providers`** | OpenAI Chat Completions and Anthropic Messages adapters that implement `ModelProvider` and own the HTTP/SSE transport. |
| **`felo-tools`** | `read`, `glob`, `grep`, `edit`, `write`, and foreground `shell` isolated via dependency inversion. |
| **`felo-cli`** | Thin reference terminal client demonstrating how to wire and drive `felo`. |

## Engineering Highlights

- **Watermarked Snapshot Subscriptions (`stream_epoch`)**: `Harness` serializes session projection updates and returns an atomic `(SessionSnapshot, EventReceiver)` pair. Consumers apply only events matching `stream_epoch` with `event_seq > last_event_seq`, enabling lossless resync on lag or eviction.
- **Hashline Edits and Optimistic Conflict Detection**: `read` and `grep` emit line numbers with short line hashes (`hashline`). Before atomically replacing the file, `edit` checks its SHA-256 checksum and refuses to write if it detects a change. A concurrent write between the check and the rename can still be overwritten.
- **Two-Phase Race-Free Approval**: Approval waiters are registered under a unique `ApprovalId` before emitting `Event::ApprovalRequested`, eliminating approval race conditions; policy `Deny` bypasses the gate entirely.
- **Three-Phase Cooperative Cancellation**: Clean cancellation across streaming responses, pending approvals, and foreground shell executions—completing journaled tool calls with explicit terminal outcomes (`CancelledBeforeExecution` / `CancelledDuringExecution`).
- **Zero-`unsafe` Unix Process-Group Cleanup**: Foreground `shell` runs in an isolated process group via `rustix`, sending graceful termination with escalation on timeout or cancellation while bounding `stdout`/`stderr` capture.

## Embed as a Library

Add these dependencies to your `Cargo.toml`:

```toml
[dependencies]
felo = "0.3"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

This example streams text for a single turn and denies requests that require approval.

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
        .system_prompt("Inspect the workspace, make minimal edits, and verify with tests.")
        .spawn(&tokio::runtime::Handle::current());

    let session = harness.create_session(".", OpenAiChatProvider::PROVIDER_NAME, "gpt-4o").await?;
    let (_snapshot, mut events) = harness.subscribe(&session.id).await?;

    harness
        .send(Command::Submit {
            command_id: CommandId::new("cmd-1"),
            session_id: session.id.clone(),
            mode: Default::default(),
            text: "List the crates in this workspace.".into(),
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
                eprintln!("Missed {skipped} events. Resubscribing.");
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

The `tools` and `providers` features are enabled by default. To supply your own tools and model providers, disable both defaults. You can also enable either feature individually with Cargo's `features` list.

```toml
felo = { version = "0.3", default-features = false }
```

## Quick Start (CLI)

### Prerequisites
- Rust toolchain supporting **Edition 2024** (`rustup update stable`)
- An OpenAI Chat Completions–compatible or Anthropic Messages–compatible endpoint, plus an API key if required

### Run from Source

```bash
git clone https://github.com/wangtao94/felo.git
cd felo

export OPENAI_API_KEY="your-api-key"
export OPENAI_MODEL="gpt-4o"
# Optional: point to any OpenAI-compatible provider
# export OPENAI_BASE_URL="https://api.openai.com/v1"

# Interactive mode (/exit or /quit to leave)
cargo run --package felo-cli --bin felo -- --workspace .

# One-shot mode
cargo run --package felo-cli --bin felo -- --workspace . --prompt "Summarize this repository structure"
```

Use `--provider openai_chat` (default, alias `openai`) or `--provider anthropic`. Set `OPENAI_MODEL` / `OPENAI_API_KEY` for OpenAI Chat Completions or `ANTHROPIC_MODEL` / `ANTHROPIC_API_KEY` for Anthropic Messages. To configure endpoints, use `OPENAI_BASE_URL`, `ANTHROPIC_BASE_URL`, or `--base-url`.

Sessions use in-memory SQLite by default. Use `--persist` to save sessions to `sessions.db` in the platform's local data directory. Use `--db PATH` or `FELO_DB_PATH` for a custom database and specify the same path when listing or resuming.

```bash
# Save an Anthropic session and enable thinking for recognized models
export ANTHROPIC_API_KEY="your-api-key"
export ANTHROPIC_MODEL="claude-sonnet-4-6"
cargo run -p felo-cli -- --provider anthropic --thinking auto --persist

# List saved sessions, then set SESSION_ID to one of the listed IDs
cargo run -p felo-cli -- --list-sessions
cargo run -p felo-cli -- --session "$SESSION_ID"

# Resume with a different provider and model
cargo run -p felo-cli -- --session "$SESSION_ID" --provider openai --model gpt-4o
```

Resume uses the saved workspace, provider, and model by default. For Anthropic, `--thinking adaptive` and `--thinking BUDGET_TOKENS` select a mode explicitly, and `--max-tokens N` sets the output limit. The CLI loads `AGENTS.md` from the platform config directory if present. Use `--global-instructions PATH` or `FELO_GLOBAL_INSTRUCTIONS` to select a different file. Run `felo --help` for all flags and environment variables.

## Roadmap

See [`.compass/spec/roadmap.md`](./.compass/spec/roadmap.md) for detailed milestone definitions and acceptance criteria.

- [x] **v0.1 (M0)** — Core Agent Loop, 6 Built-in Tools, Approval & Cancel, OpenAI Chat Completions, Embeddable `felo` Crate & CLI
- [x] **v0.2 (M1)** — SQLite WAL Crash Recovery (`InterruptedUnknown`), Anthropic Messages, Two-Layer Project Instructions, Thinking and Token Usage, CLI Session Resume and Model Switching
- [x] **v0.3 (M2)** — Session Input Queue (`followup` / `steer` / `interrupt`) & Managed Background Tasks (Non-Blocking Shell, Bounded Rolling Logs, Independent Stop, Event-Driven Completion Wakeups)
- [ ] **v0.4 (M3)** — Interactive UI (`felo-app`) with Watermarked Subscriptions, Delta Batching, Inline Approvals, Queue & Background Task Views
- [ ] **v0.5 (M4)** — Context Engineering & Dogfooding: Compaction, Progressive Markdown Instructions, Skills (`SKILL.md`), Parallel Read-Only Tools, Scoped Approvals
- [ ] **v1.0 (M5)** — Ecosystem & Cross-Platform: Optional MCP Client, ACP (Agent Client Protocol) Bridge, Windows Job Object Support, Prebuilt Releases
- [ ] **Long-Term / Exploratory** — A2A (Agent2Agent) Protocol & Multi-Agent Delegation

## Design & Architecture Docs

- [Documentation Index](./.compass/INDEX.md)
- [Product Specification](./.compass/spec/product.md)
- [Technical Architecture](./.compass/spec/architecture.md)
- [ADR-0001: Static Core Loop](./.compass/adr/0001-static-core-loop.md)
- [ADR-0002: In-Process Events & UI Bridge](./.compass/adr/0002-in-process-events-and-ui-bridge.md)
- [ADR-0003: SQLite Intent-First Persistence](./.compass/adr/0003-sqlite-intent-first-persistence.md)

## License

Licensed under the **MIT + NO CLAUDE License (MITNC-1.0)** — see [LICENSE](./LICENSE) for full terms.
