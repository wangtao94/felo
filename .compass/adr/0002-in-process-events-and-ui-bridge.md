# ADR-0002: UI 无关的纯数据 Command/Event 契约与事件桥接

- **状态**：Accepted
- **日期**：2026-11-26（2026-12-08 修订为前端技术栈无关）
- **关联规格**：`spec/architecture.md` 第 3、4 节

## 背景

`felo` 后端依赖 Tokio 处理 HTTP/SSE 流、文件与子进程 I/O，而前端 UI 选型待定（可能是进程内 Rust 原生桌面框架、TUI，也可能是通过本地协议壳接入的 Web/Tauri 客户端）。同时，部分现代产品（如 OpenCode、`dsh`、Codex App Server）采用独立进程 + HTTP/WS/JSON-RPC 解耦前后端。

## 决策

1. V1 采用**强类型纯数据 `felo_protocol::{Command, Event, SessionSnapshot}`**（独立 `felo-protocol` crate，仅依赖 `serde`/`serde_json`，不引入 `tokio` 或任何 UI 依赖，从编译期物理禁止夹带回调或 Channel），由 `HarnessHandle` 暴露给所有宿主（`felo-cli`、未来 `felo-ui` 或薄跨进程壳 `felo-server`），V1 暂不引入 HTTP/WS 或 stdio JSON-RPC 中间层。
2. 所有事件携带 `session_id`、`turn_id`、必要的 `item_id`、`stream_epoch` 和单调 `event_seq`；前端通过 `EventBridge` 订阅时先取**带水位快照**再接增量事件。
3. `EventBridge` 对密集正文 `TextDelta` 按 `item_id` 合批提交给前端视图投影 `SessionView`，**审批、终态与取消控制走高优先级路径**，不被渲染积压阻塞。

## 备选方案与取舍

| 方案 | 优点 | 缺点 / 否决原因 |
| :--- | :--- | :--- |
| 纯数据 Command/Event + 快照 + `HarnessHandle`（选定） | 零序列化与进程管理开销、编译期契约校验、UI 技术栈完全无关；未来若选 Web/跨进程前端只需加一层薄转发壳 | V1 暂不直接提供独立外部客户端连接（按需在后续阶段加薄壳） |
| V1 直接上独立 Daemon + HTTP/WS/JSON-RPC | 天然支持多端连接与热重启 UI | 引入端口/进程守护、鉴权、编解码与断线重连复杂度，偏离 V1 闭环 |
| 前端视图层直接调用 Tokio/Provider | 代码行数最少 | UI 与状态机强耦合，换 UI 等于重写内核，无法通过 `felo-cli` 独立验收 |

## 影响与约束

- `felo-core` 与 `felo-protocol` 必须保持对任何 UI 框架零依赖；任何前端禁止绕过 `HarnessHandle`（或薄协议壳）直接修改核心状态。
- 取消请求与审批决定必须携带目标 `turn_id` / `approval_id`，后端自动丢弃过期回合的事件与决定。
