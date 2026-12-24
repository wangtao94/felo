# ADR-0001: 采用静态装配的内置核心循环

- **状态**：Accepted
- **日期**：2026-11-26
- **关联规格**：`spec/architecture.md` 第 2 节

## 背景

现代 Agent Harness 存在两类典型装配路线：
1. 以 `dsh`（DeepSeek Harness）为代表的 Cordis 微内核 + 动态插件树（Loop、工具、审批、存储均作为可热拔插插件注册）；
2. 以 Zed Agent、OpenAI Codex CLI、Pi 为代表的静态装配内置核心循环，通过清晰接口隔离外部能力。

`felo` 的目标是系统学习并实践现代 Harness 核心概念与架构设计，V1 强调极简闭环，同时需保留面向 V2 渐进扩展与任意 UI 前端接入的能力。

## 决策

`felo-core` 采用**静态装配的内置核心循环**，在 5 个关键边界（`ModelProvider`、`Tool`、`ApprovalGate`、`SessionStore`、`ContextBuilder`）定义薄 Rust Trait，由宿主（`felo-cli` / `felo-app`）直接组合注入，不引入动态插件框架或依赖注入容器。

## 备选方案与取舍

| 方案 | 优点 | 缺点 / 否决原因 |
| :--- | :--- | :--- |
| 静态装配 + 5 个薄 Trait（选定） | 类型检查完备、调试链路直观、单测可直接注入假替身、V2 渐进扩展零重构 | 不支持运行时第三方插件热加载（非本项目目标） |
| Cordis 式动态插件微内核 | 极高可扩展性，适合多 profile 平台化分发 | 装配复杂度、生命周期卸载顺序与类型擦除成本远超学习与最小闭环需求 |

## 影响与约束

- `felo-core` 禁止出现通用服务定位器（Service Locator）或动态插件注册表。
- 新增能力（如 V2 会话级审批、自动压缩、Responses API）统一通过新增 Trait 实现接入，不得修改核心状态机主干。
