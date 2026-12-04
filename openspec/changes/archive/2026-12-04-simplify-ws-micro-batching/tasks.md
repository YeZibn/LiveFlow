## 1. 简化微批逻辑与增加字节上限

- [x] 1.1 在 `application.yaml` 新增 `liveflow.room-messages.batch-max-bytes`（默认 `16384`）配置项
- [x] 1.2 更新 `RoomSocketHandler`：移除 `Room.lastFlushedAt` 与冷房首条直发分支，新增 `batchMaxBytes` 与 `Room.pendingBytes`，在 `deliver()` 实现条数/字节双容量提前 Flush，并在 `disconnected`/`stop`/`retiring` 与 `flushLocked` 中同步清零 `pendingBytes`

## 2. 测试验证

- [x] 2.1 更新 `RoomSocketMicroBatchTest` 覆盖窗口到期（单条 `message` / 多条 `messages`）、条数上限提前 Flush、字节上限提前 Flush、`batchOpenedAt` 不重置及 `batchWindowMillis=0` 直发，执行 `./mvnw clean verify` 确保全量测试通过
