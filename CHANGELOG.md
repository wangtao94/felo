# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.0] - 2026-12-30

### Added
- **Session input queue and scheduling**: Queue inputs while a turn is active with `followup`, `steer`, and `interrupt` modes via `Command::Submit { mode, .. }`, `Command::SetInputMode`, `Command::RemoveInput`, and `Command::ResumeQueue`, backed by `Event::InputQueued`, `Event::InputModeChanged`, `Event::InputRemoved`, `Event::QueuePausedChanged`, and `Event::InputsCommitted`.
- **Managed background shell tasks**: Start commands explicitly in the background (`background: true`) or automatically promote foreground commands after timeout via `ShellTaskSupervisor` and `BackgroundShellConfig`, with bounded dual-file rolling logs, session isolation, process-group cleanup, and `BackgroundTaskManager` / `SessionTaskHandle` integration in `felo-core`.
- **Background task tools and controls**: Added `ReadTaskOutputTool` (`read_task_output`) and `StopTaskTool` (`stop_task`) (default `Allow`), plus `Command::StopTask` and `Event::BackgroundTaskUpdated` for independent task lifecycle control unaffected by turn cancellation.
- **Event-driven completion wakeups**: Completed or failed background tasks automatically trigger a new turn (or queue as `followup` when busy) with a bounded `head+tail` output summary as `Item::TaskNotification`, with single-generation loop protection, pause suppression after manual `Cancel`, and crash recovery marking unfinished tasks as `InterruptedUnknown` without replaying side effects.
- **CLI rendering for M2**: Wired managed background tasks into `felo-cli` and added terminal rendering for `[task]`, `[task notification]`, `[steer]`, and `[input ...]`.

### Changed
- **Breaking (`felo-protocol`, `felo-core`)**: `Command::Submit` now takes `mode: InputMode` (default `Followup`); `Event::TurnStarted` and `JournalEntry::TurnStarted` now carry `inputs: Vec<CommittedInput>` instead of a single `user_item_id`/`text` pair; `SessionSnapshot` includes `queued_inputs`, `queue_paused`, and `background_tasks`.
- **Docs & demo**: Updated `assets/demo.gif` to demonstrate background shell approval, non-blocking turn completion, event-driven task notification wakeup, and `read_task_output`.

## [0.2.0] - 2026-12-29

### Added
- **SQLite persistence** with WAL, atomic journal writes, and intent-first crash recovery. Unfinished tool executions are marked `InterruptedUnknown` and never replayed automatically.
- **Multi-provider support** with the `felo-providers` crate, `ModelProviderRouter`, and an `AnthropicProvider` for Messages. Anthropic supports `OpaqueBlock` continuation, budgeted or adaptive `AnthropicThinking`, and an explicit opt-in `AnthropicThinking::suggested_for_model` helper.
- **Two-layer project instructions** with an optional global file and workspace ancestry loaded at session mount, plus subdirectory instructions loaded on demand and deduplicated across restarts.
- **Session model switching** through `Command::UpdateSessionModel` and session-level `Event::SessionModelUpdated`.
- **CLI session management** with OpenAI Chat Completions and Anthropic Messages, opt-in file persistence (`--persist`, `--db`, `FELO_DB_PATH`), cross-platform data and config paths, session listing (`--list-sessions`) and resume (`--session`), and provider/model overrides on resume.
- **Stateless TTY highlighting** with standard 16-color ANSI styling (including bold tool tags, diff highlighting, and `NO_COLOR` support) while keeping non-TTY output plain text.

### Changed
- **Provider APIs**: Moved the OpenAI Chat Completions adapter to `felo-providers`, exposed as `felo::providers` through a default-enabled facade feature.
- **Assistant streaming**: Ordered `AssistantBlock` values carry text, visible thinking, and redacted thinking through streaming, snapshots, and committed history.
- **Token accounting**: Normalized input, output, and optional cache counts across providers and persisted session totals.
- **CLI output**: Uses SQLite in memory by default with a concise domain-neutral system prompt, displays loaded instruction sources, streamed thinking, crash recovery notices, and formats byte sizes (`B`/`KiB`/`MiB`/`GiB`) and token counts (`k`/`M`/`B`) with compact units.
- **Breaking (`felo-core`)**: Renamed `HarnessHandle` to `Harness` (now the public, cloneable control handle with `Harness::builder(...)`) and made the background actor private as `HarnessActor`.
- **Breaking (`felo-core`)**: Renamed `YoloApproveGate` to `YoloApprovalGate` to align with `ApprovalGate` and `InteractiveApprovalGate`.

## [0.1.0] - 2026-12-24

### Added
- **5-crate Rust Workspace (`#![forbid(unsafe_code)]`)**:
  - `felo`: thin embeddable facade crate re-exporting `protocol`, `core`, and optional `tools`.
  - `felo-protocol`: pure JSON-serializable `Command`, `Event`, `EventEnvelope`, `SessionSnapshot`, and `OpaqueBlock` contracts.
  - `felo-core`: Harness actor runtime, single-active-turn state machine, watermarked snapshot subscriptions with `stream_epoch` generation, two-phase race-free approval gate, three-phase cooperative cancellation, and OpenAI Chat Completions SSE streaming provider.
  - `felo-tools`: 6 built-in tools (`read`, `glob`, `grep`, `edit`, `write`, foreground `shell`) with canonical workspace path boundaries, hashline + SHA-256 optimistic conflict detection, bounded diff previews, and zero-`unsafe` Unix process-group cleanup.
  - `felo-cli`: thin reference composition root and interactive/one-shot terminal runner (`felo` binary).
- **Open-Source Infrastructure**: MITNC-1.0 license (`LICENSE`), bilingual documentation (`README.md` / `README.zh-CN.md`), and GitHub Actions CI/Release workflows.
