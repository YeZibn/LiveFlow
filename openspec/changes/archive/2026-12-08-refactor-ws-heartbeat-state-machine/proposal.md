## Why

当前 `RoomSocketHandler.Connection` 使用 `pingDue`、`pingInFlight`、`pongReceivedInFlight`、`awaitingPong` 四个零散的 `boolean` 字段表达 WebSocket 心跳阶段，理论上存在 16 种组合，而实际合法状态仅有 5 种互斥阶段，造成 `maintainReadyLocked`、`writeLoop`、`handlePongMessage` 三处协作逻辑阅读与维护心智负担偏高。将其收拢为单一显式枚举状态机 `HeartbeatState`，可以在完全不改变外部协议和并发语义的前提下显著提升代码清晰度与可维护性。

## What Changes

- 在 `RoomSocketHandler` 中新增内部枚举 `HeartbeatState { IDLE, DUE, SENDING, SENDING_ACKED, AWAITING_PONG }`，用单个 `heartbeat` 字段替换 `Connection` 中原有的 4 个心跳布尔字段（`pingDue`、`pingInFlight`、`pongReceivedInFlight`、`awaitingPong`）。
- 同步简化 `readyLocked`、`closeLocked`、`maintainReadyLocked`、`writeLoop` 与 `handlePongMessage` 中的心跳状态判断与迁移逻辑，保持既有的 20s 间隔、10s 超时（仅在 `Ping` 实际写出后计时）、`Ping` 优先插队以及 `Pong` 早于 `sendMessage` 返回防假超时语义 100% 等价不变。
- 回归运行既有后端单元测试（`RoomSocketHandlerTest` 与 `RoomSocketMicroBatchTest`）并同步更新设计文档 `docs/design/performance/phase4-ws-recovery-simplification-and-heartbeat-fix.md` 状态为已实现。

## Capabilities

### New Capabilities

（无）

### Modified Capabilities

（无——本次为纯内部状态机重构，不改变任何外部规格行为，已在 `.openspec.yaml` 中声明 `skip_specs: true`。）

## Impact

- 后端代码：`backend/liveflow-api/src/main/java/com/liveflow/api/room/message/RoomSocketHandler.java`
- 后端回归测试：`backend/liveflow-api/src/test/java/com/liveflow/api/room/message/RoomSocketHandlerTest.java`、`RoomSocketMicroBatchTest.java`
- 设计文档：`docs/design/performance/phase4-ws-recovery-simplification-and-heartbeat-fix.md`
