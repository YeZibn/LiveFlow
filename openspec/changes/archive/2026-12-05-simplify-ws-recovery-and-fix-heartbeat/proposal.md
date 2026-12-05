## Why

当前弹幕恢复链路同时维护了每 3 秒全房间轮询的 `history_progress` 广播与前端 `latestSeen - 20` 最多 5 页（500 条）的自动追赶，既与 50 条前端实时窗口严重错配、浪费数据库和带宽，又因仅依赖最大落库序号而无法覆盖迟到落库。同时，WebSocket 心跳 `Ping` 在入队时即开始 10 秒 `Pong` 倒计时，慢写累积超过 10 秒会在 `Ping` 尚未写出时误杀存活连接。需要将读/收链路收敛为「WebSocket 推实时、MySQL 查历史、就绪时用一页历史建立窗口」的极简模型，并独立修正心跳计时与竞态。

## What Changes

- **移除 `history_progress` 周期轮询与多页自动追赶**：
  - 后端 `RoomSocketHandler` 删除 `@Scheduled(fixedDelay = 3000) notifyHistoryProgress()`、`HistoryFrame`、`Connection.lastHistoryProgress` 以及对 `RoomHistoryService` 的依赖。
  - 前端 `roomMessagesClient.ts` 移除 `history_progress` 解码分支，支持为 `requestRoomHistory` 传入 `limit` 参数并按动态 `pageLimit` 校验分页游标。
  - 前端 `useRoomMessages.ts` 移除 `latestSeen`、`history_progress` 处理、`0–1500ms` 抖动延迟与 `latestSeen - 20` 最多 5 页 `afterSeq` 自动追赶；首次进房、WebSocket 重连、订阅恢复（`resync_required`）三种场景统一复用单次 `limit=50` 最近历史快照，期间继续接收实时帧，合并比快照更新的实时弹幕并保留最新 50 条。
  - 保持既有 `100 / 50 / 2s / 128` 丢旧保新背压策略，背压丢帧只记指标、不触发历史请求；上翻回看 `loadOlder(beforeSeq)` 与写入可靠性保持不变。
- **独立修正 WebSocket 心跳 `Ping` 计时与竞态**：
  - `maintainReadyLocked` 到点不再将 `PingMessage` 压入 `outgoing` 队尾或提前开启 10 秒倒计时，仅置 `pingDue = true` 并唤醒写线程。
  - `writeLoop` 优先插队写出 `PingMessage`，并在 `sendMessage(ping)` 实际返回后才以写出完成时刻启动 10 秒 `Pong` 超时计时。
  - 通过 `pingInFlight` + `pongReceivedInFlight` 状态守卫处理 `Pong` 在 `sendMessage(ping)` 返回前即回调到达的竞态，杜绝假超时。

## Capabilities

### New Capabilities

（无）

### Modified Capabilities

- `room-messages`: 简化「本机同房间实时分发」与「房间弹幕面板与恢复」的恢复语义（移除 `history_progress` 推送与多页 `afterSeq` 自动追赶，统一为就绪/重连/订阅恢复单次拉取最近 50 条快照），并在「房间接收连接鉴权」/「本机同房间实时分发」明确心跳 `Ping` 优先写出与实际写出后计时的连接层语义，同时同步「三实例的分区接管与客户端恢复」中的重连恢复口径。

## Impact

- **后端代码与测试**：`backend/liveflow-api/src/main/java/com/liveflow/api/room/message/RoomSocketHandler.java`、`RoomSocketHandlerTest.java`、`RoomSocketMicroBatchTest.java`、`AuthIntegrationTest.java`
- **前端代码**：`frontend/src/room/roomMessagesClient.ts`、`frontend/src/room/useRoomMessages.ts`
- **对外 HTTP 契约**：`GET /api/v1/rooms/{roomId}/messages` 继续保留 `limit`、`beforeSeq` 与向后兼容的 `afterSeq`/`throughSeq` 参数，无破坏性 HTTP 变更
- **设计参考**：`docs/design/performance/phase4-ws-recovery-simplification-and-heartbeat-fix.md`
