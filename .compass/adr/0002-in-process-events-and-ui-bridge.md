# ADR-0002: UI 无关的纯数据 Command/Event 契约与事件桥接

- **状态**：Accepted
- **日期**：2026-11-26（2026-12-08 修订为前端技术栈无关）
- **关联规格**：`spec/architecture.md` 第 3、4 节

## 背景

`felo` 后端基于 Tokio 处理流式请求、文件与子进程 I/O，前端 UI 选型待定（可能为进程内 Rust 原生 UI/TUI，也可能是跨进程 Web/Tauri）。需要确定前后端边界协议形态。

## 决策

1. V1 采用**进程内强类型纯数据协议**（独立 `felo-protocol` crate，仅依赖 `serde`/`serde_json`，物理禁止夹带回调、`Arc` 或 Channel），经 `HarnessHandle` 暴露给宿主，暂不引入独立 Daemon 与 HTTP/WS 或 JSON-RPC 中间层。
2. 事件流采用带水位快照订阅、按 `item_id` 合批与双优先级通道（详细契约见 `spec/architecture.md` 第 3、4 节）。

## 备选方案与取舍

| 方案 | 优点 | 缺点 / 否决原因 |
| :--- | :--- | :--- |
| 纯数据契约 + `HarnessHandle`（选定） | 零进程管理开销、编译期校验、UI 技术栈无关；未来接跨进程前端只需加薄转发壳 | V1 不直接提供独立外部客户端连接（按需后补薄壳） |
| V1 直接上独立 Daemon + HTTP/WS/JSON-RPC | 天然支持多端连接与热重启 UI | 端口守护、鉴权、编解码与断线重连复杂度偏离 V1 闭环 |
| 前端直接调用 Tokio/Provider | 初期代码最少 | UI 与状态机强耦合，无法经 `felo-cli` 独立验收 |

## 影响与约束

- `felo-core` 与 `felo-protocol` 必须对任何 UI 框架零依赖；前端禁止绕过 `HarnessHandle`（或薄协议壳）修改核心状态。
- `Cancel` 与 `ResolveApproval` 须绑定目标 `turn_id` / `approval_id`，后端自动幂等丢弃过期请求。
