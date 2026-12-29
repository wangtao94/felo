# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- **SQLite persistence** with WAL, atomic journal writes, and intent-first crash recovery. Unfinished tool executions are marked `InterruptedUnknown` and never replayed automatically.
- **Multi-provider support** with the `felo-providers` crate, `ModelProviderRouter`, and an `AnthropicProvider` for Messages. Anthropic supports `OpaqueBlock` continuation and budgeted or adaptive `AnthropicThinking`.
- **Two-layer project instructions** with an optional global file and workspace ancestry loaded at session mount, plus subdirectory instructions loaded on demand and deduplicated across restarts.
- **Session model switching** through `Command::UpdateSessionModel` and `Event::SessionModelUpdated`.
- **CLI session management** with OpenAI Chat Completions and Anthropic Messages, opt-in file persistence, cross-platform data and config paths, session listing and resume, and provider/model overrides on resume.

### Changed
- **Provider APIs**: Moved the OpenAI Chat Completions adapter to `felo-providers`, exposed as `felo::providers` through a default-enabled facade feature.
- **Assistant streaming**: Ordered `AssistantBlock` values carry text, visible thinking, and redacted thinking through streaming, snapshots, and committed history.
- **Token accounting**: Normalized input, output, and optional cache counts across providers and persisted session totals.
- **CLI output**: Uses SQLite in memory by default and displays loaded instruction sources, streamed thinking, crash recovery notices, and per-turn and cumulative token usage.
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
