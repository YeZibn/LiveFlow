## 1. 后端微批合并帧实现

- [x] 1.1 在 `application.yaml` 新增 `liveflow.room-messages.batch-window-millis`（默认 `80`）与 `batch-max-size`（默认 `20`）配置项
- [x] 1.2 在 `RoomSocketHandler` 中扩展 `Room` 微批缓冲状态（`pending`、`batchOpenedAt`、`lastFlushedAt`）及 `MessageItem`/`BatchMessageFrame` 协议记录
- [x] 1.3 更新 `deliver()` 实现冷热自适应（稀疏首条直发、连续流合包、满 `batchMaxSize` 提前 flush、`batch-window-millis=0` 直发），新增 `@Scheduled(fixedDelay = 25)` 的 `flushBatches()`，并在 `disconnected`/`stop`/`retiring` 时清理 `pending`

## 2. 前端批量帧解码与消费

- [x] 2.1 更新 `frontend/src/room/roomMessagesClient.ts` 的 `RoomFrame` 类型与 `decodeRoomFrame()`，抽取 `decodeRoomMessage()` 并支持 `messages` 批量帧严格校验
- [x] 2.2 更新 `frontend/src/room/useRoomMessages.ts` 处理 `frame.type === 'messages'`，调用 `receiveMessages(frame.items, false)` 批量合并

## 3. 测试验证与 1,500 连接高扇出对比压测

- [x] 3.1 补充 `RoomSocketHandler` 微批合包单元测试（冷房直发、连续合包、满批提前 flush、关闭合包、断开清理），运行后端 `./mvnw clean verify` 与前端 `npm run build`
- [x] 3.2 升级压测客户端支持 `messages` 批量帧逐条计数/去重/延迟采样，在相同三实例 1,500 连接环境下压测 20/35/40 条/秒（目标突破 5 万+ 条/秒扇出），输出第二阶段对比压测报告
