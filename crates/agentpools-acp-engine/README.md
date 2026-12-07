# `agentpools-acp-engine` Sidecar 适配器

> 这里是 `agentpools` 对 [`@yitom/acp-client`](https://github.com/yitom486/acp-client) 的 `acp-engine` Sidecar 协议适配器。
>
> 通过轻量级 stdio JSON-RPC 对接 `acp-engine`，一次接入即可在 Rust / Node.js / Python 中复用 `@yitom/acp-client` 的全量运行时插件、方言归一、资源投递（`AGENTS.md` / Skills）与鉴权探测能力。

---

## 并发模式：默认单进程多线程复用（可显式切换多进程）

| 模式 | 实现类型 | API v2 配置方式 | 适用场景 |
| --- | --- | --- | --- |
| **共享进程并发（默认）** | [`SharedAcpEngineBackend`](src/shared_process.rs) | 省略 `sharedProcess` 或设为 `true` | 相同连接配置（`program` / `engineRuntime` / `cwd` / `env` 等）的 Worker 自动复用同一 `acp-engine` Sidecar 进程，各 Worker 持有独立 `sessionId` 并由原生线程并发调度；不同连接配置自动按 Profile 分组。 |
| **独立进程隔离（显式）** | [`AcpEngineBackend`](src/lib.rs) | 在池级别或单个 Agent 上显式设置 `sharedProcess: false` | 每个 Worker 独占一个 `acp-engine` 子进程，适合仅支持单会话的底层 CLI（如 `claude-native`）或强崩溃隔离场景。 |

---

## 核心特性

1. **按 Profile 自动分组与断线自愈**：`SharedAcpEngineBackend` 会对相同连接 Profile 共用一个 Sidecar，若底层连接意外断开（`-32002 ACP_NOT_CONNECTED`），在重新开启会话时自动重建连接一次。
2. **无人值守权限与交互保护**：自动响应 `permission/request`（`autoApprovePermissions` 时尊重 `nonAutoApprovable` 标记，否则安全拒绝，或交由自定义 `AcpEnginePermissionHandler`）与 `elicitation/request`（自动回包取消，防止阻塞）。
3. **统一实时流式与取消中断**：将 `session/update` 实时映射为 `StreamEvent`（`text_delta` / `thought_delta` / `tool_call` / `usage`）与 `ActivityEvent`，并发送带 `id` 的 `session/cancel` RPC 中断活跃轮次。
