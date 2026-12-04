## Why

在第一阶段优化后的 1,500 并发 WebSocket 连接阶梯扇出压测中，单条弹幕独立下发一帧的推送模型在约 1.45 万帧/秒处触及天花板（1,500 连接 × 20 条/秒 = 30,000 帧/秒时，因每连接独立阻塞写放大和 JDK 21 虚拟线程 Pinning，触发 1,386 次 `1013 SERVICE_OVERLOAD` 背压断连）。本变更在房间维度引入冷热自适应的微批合并帧推送机制，在不牺牲冷房低延迟体验的前提下，将高扇出场景的 WS 写帧频次降低一个数量级，突破 5 万+ 条/秒的扇出交付能力。

## What Changes

- **WebSocket 协议扩展**：在保留既有单条 `message` 帧的同时，新增批量下行帧 `{"type":"messages","items":[...]}`（`items` 为非空消息数组，每项字段与 `message` 一致）。
- **后端房间级微批合并与冷热自适应（`RoomSocketHandler`）**：
  - 稀疏弹幕（距上次推送超过微批窗口且缓冲为空）直接以 `message` 单帧即时下发，保持 0 额外等待；
  - 连续弹幕流自动进入可配置微批窗口（默认 `80ms` / 上限 `20` 条），定时或满量 flush 时整批仅序列化一次 `TextMessage` 共享扇出给所有 `READY` 成员（1 条仍发 `message`，≥2 条发 `messages`）；
  - 支持 `liveflow.room-messages.batch-window-millis=0` 一键回退逐条直发；房间退订、断开或停机时清理未发缓冲。
- **前端批量帧解码对接**：`roomMessagesClient.ts` 的 `decodeRoomFrame` 增加 `messages` 批量帧校验解码，`useRoomMessages.ts` 收到后直接交由既有 `receiveMessages(frame.items, false)` 批量合并渲染。

## Capabilities

### New Capabilities

（无新增独立能力）

### Modified Capabilities

- `room-messages`: 扩展 WebSocket 实时下行帧契约支持 `messages` 微批合并帧，并定义房间级冷热自适应合包、定时/定量刷出及配置开关行为。

## Impact

- **后端代码**：`liveflow-api`（`RoomSocketHandler.java`、`application.yaml`）及对应单元测试。
- **前端代码**：`frontend/src/room/roomMessagesClient.ts`、`frontend/src/room/useRoomMessages.ts`。
- **兼容性与部署**：完全保留既有 `message` 单帧格式；滚动升级时先发布前端兼容两类帧，再开启后端微批窗口（或先以 `batch-window-millis=0` 部署后端）。
