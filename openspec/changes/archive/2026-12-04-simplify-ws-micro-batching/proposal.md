## Why

现有的 WebSocket 房间微批实现包含 `lastFlushedAt` 与“冷房首条直发”的隐式状态分支，在 80ms（处于人眼 100–150ms 感知阈值内）的短窗口下属于过度设计，且会导致空闲房间突发 2–3 条弹幕被拆成多帧发送。借鉴 Kafka Producer 经典的 `linger.ms + batch.size` 模型，将房间微批简化为统一的时间窗口 + 数量上限 + 字节上限三阈值触发 Flush，可以显著降低代码复杂度与维护成本，同时增加单批字节上限防大包风险。

## What Changes

- **移除冷热隐式判断**：删除 `Room.lastFlushedAt` 及 `deliver()` 中的冷房首条直发分支，所有到达弹幕统一进入房间 `pending` 缓冲（仅在 `pending` 为空时记录 `batchOpenedAt`，后续消息不重置）。
- **新增批次字节上限保护**：新增 `liveflow.room-messages.batch-max-bytes` 配置（默认 `16384` = 16 KB）与 `Room.pendingBytes` 计数，当满足 `pending.size >= batchMaxSize` 或 `pendingBytes >= batchMaxBytes` 或 `now - batchOpenedAt >= batchWindowNanos` 时统一触发 `flushLocked`。
- **保持协议与降级完全兼容**：单条 Flush 仍发 `message` 单帧、≥ 2 条发 `messages` 批量帧；`batch-window-millis=0` 仍一键退化为逐条直发；前端无需改动。

## Capabilities

### New Capabilities

（无新增对外能力）

### Modified Capabilities

- `room-messages`: 将 `WebSocket 热点房间微批合并帧下发` 简化为 Kafka 式统一微批行为（移除冷房首条直发要求，补充批次字节上限 `batch-max-bytes` 触发条件）。

## Impact

- **后端代码**：`liveflow-api`（`RoomSocketHandler.java`、`application.yaml`）及 `RoomSocketMicroBatchTest.java`。
- **前端代码**：无需任何变更（`message` / `messages` 协议格式保持不变）。
