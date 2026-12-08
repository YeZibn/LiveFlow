## 1. 心跳状态机重构

- [x] 1.1 在 `RoomSocketHandler` 中新增内部枚举 `HeartbeatState { IDLE, DUE, SENDING, SENDING_ACKED, AWAITING_PONG }`，并将 `Connection` 中 4 个心跳布尔字段（`pingDue`、`pingInFlight`、`pongReceivedInFlight`、`awaitingPong`）替换为 `HeartbeatState heartbeat = HeartbeatState.IDLE`
- [x] 1.2 同步改造 `readyLocked`、`closeLocked`、`maintainReadyLocked`、`writeLoop` 与 `handlePongMessage` 的心跳状态判断与迁移逻辑，保持外部行为 100% 等价

## 2. 验证与文档同步

- [x] 2.1 运行后端单元测试验证 `RoomSocketHandlerTest` 与 `RoomSocketMicroBatchTest` 全通过
- [x] 2.2 同步更新 `docs/design/performance/phase4-ws-recovery-simplification-and-heartbeat-fix.md` 的文档状态为已实现并验证
