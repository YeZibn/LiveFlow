## 1. 后端清理 `history_progress` 与修正心跳 `Ping`

- [x] 1.1 在 `RoomSocketHandler.java` 中删除 `@Scheduled(fixedDelay = 3000) notifyHistoryProgress()`、`HistoryFrame`、`Connection.lastHistoryProgress` 及不再使用的 `RoomHistoryService` 字段依赖（保持构造器清晰并同步更新调用方）。
- [x] 1.2 在 `RoomSocketHandler.java` 中重构心跳状态机：用 `lastActivityAt`、`pingSentAt`、`pingDue`、`pingInFlight`、`pongReceivedInFlight`、`awaitingPong` 替代原 `lastPing` 提前计时；`maintainReadyLocked` 到点仅置 `pingDue = true` 并唤醒 `writeLoop`，`writeLoop` 优先于 `outgoing` 插队发出 `PingMessage` 并在实际写出完成后才启动 10 秒超时计时；`handlePongMessage` 妥善处理 `Pong` 早于 `sendMessage` 返回的竞态；支持构造器注入可控心跳间隔/超时参数以便单测。

## 2. 前端恢复链路简化与 `limit=50` 建窗

- [x] 2.1 在 `frontend/src/room/roomMessagesClient.ts` 中移除 `history_progress` 帧类型与解码分支，为 `requestRoomHistory` 增加可选 `limit` 参数，并将分页条数与游标校验由硬编码 `100` 改为按实际 `pageLimit` 校验。
- [x] 2.2 在 `frontend/src/room/useRoomMessages.ts` 中移除 `latestSeen`、`history_progress` 处理、`0–1500ms` 抖动延迟与 `latestSeen - 20` 最多 5 页 `afterSeq` 自动追赶；将首次进房、WebSocket 重连、订阅恢复（`resync_required`）统一为单次 `requestRoomHistory(..., { limit: 50 })`，期间继续接收实时帧，返回后以快照为基准合并晚于快照上界的实时弹幕并裁至最新 50 条；保留 `loadOlder(beforeSeq)` 上翻回看行为不变。

## 3. 测试补齐、全量验证与文档同步

- [x] 3.1 在 `RoomSocketHandlerTest.java` 中新增心跳专项单测：覆盖慢写累计超过心跳超时阈值时不误杀且 `Ping` 优先插队发出、`Pong` 在 `sendMessage(ping)` 返回前回调不触发假超时，以及 `Ping` 实际写出后超时未收 `Pong` 以 `SESSION_NOT_RELIABLE` 关闭释放许可。
- [x] 3.2 同步更新 `RoomSocketMicroBatchTest.java`（适配构造器）与 `AuthIntegrationTest.java`（移除已下线的 `notifyHistoryProgress` 断言，保留历史进度持久层验证）。
- [x] 3.3 执行后端 `./mvnw clean verify` 与前端 `npm run build`，并同步更新 `docs/design/performance/phase4-ws-recovery-simplification-and-heartbeat-fix.md`、`docs/design/room-messages/v2/storage.md`、`docs/design/room-messages/v2/api.md` 与 `docs/design/room-messages/v2/design.md` 的已实现状态。
