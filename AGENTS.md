# AGENTS.md

本项目是 **`felo`** —— 一个基于 Rust 后端、前后端边界清晰（UI 技术栈待定、可插拔接入）的极简 Agent Harness。
目标是在保持“只做核心、必要、大多数现代 Agent 都支持的闭环功能，不做边角料”的前提下，系统性学习并实践现代 Harness 架构设计。

## 必读入口（面向参与本仓库开发的 Coding Agent）

- **协作与开发流程**：[.compass/workflow.md](.compass/workflow.md)
  - 首次进入本仓库、规划任务、修改文档或交付前读取。
- **资料总索引（按需加载）**：[.compass/INDEX.md](.compass/INDEX.md)
  - 执行任何非琐碎的设计、实现或评审前，先查总索引，仅按触发条件加载相关文档，不要全量通读，也不要凭记忆臆断。

## 核心纪律

1. **规格先行**：需求或架构发生实质变更时，先更新 `.compass/spec/`（及必要时的 `.compass/adr/`），再修改代码。
2. **克制范围**：拒绝未经确认的抽象层、插件框架、兼容层与边角料功能。
3. **以代码与真值为准**：若代码与 `.compass/spec/` 冲突，立即向用户报告冲突点，不得私自绕过。
4. **对外英文，对内中文**：源码注释、`cargo doc`、Git 提交信息（Conventional Commits）与公开文档（`README.md`、`CHANGELOG.md`）统一使用英文；`.compass/`、本文件与日常协作使用中文。
5. **GitHub Flow 与写操作审批**：禁止直推 `main`，改动经短命分支与 PR 合入（单主题 PR 用 Squash Merge，多阶段原子提交 PR 用 Rebase and merge），保持主干线性常绿；单提交原子可编译；分支、提交、推送、打 tag 与历史改写须经人类批准。

## 标准校验命令

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo test -p felo --no-default-features
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
```
