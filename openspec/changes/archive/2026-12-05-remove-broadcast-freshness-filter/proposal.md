## Why

在移除 `history_progress` 周期补拉之后，Kafka 广播消费组遗留的 10 秒墙钟新鲜度过滤会导致冷清房间在 Rebalance 超过 10 秒时静默误杀唯一弹幕，同时引入跨实例 NTP 时钟漂移风险。移除该过滤可将所有实时丢旧保新策略统一收口至 WebSocket 出站队列（基于本机单调时钟 `System.nanoTime()` 与 `100 / 50 / 2s` 双水位），使整条实时链路零跨机墙钟相减、逻辑更简洁一致。

## What Changes

- **移除广播消费组 10 秒墙钟新鲜度过滤**：
  - 在 `RoomKafkaConsumerGroupRuntime.broadcast()` 中删除 `sent.plusSeconds(10).isBefore(now)` 跳过逻辑；广播组仅负责解码、单条跳过毒丸消息与 Redis Pipeline 批量 `PUBLISH`。
  - 固化全链路时钟口径：WS 出站队列 `2s` 滞留阈值继续严格基于本机入队单调时钟（`System.nanoTime()`），`sentAt` 墙钟仅用于前端展示时间与 MySQL 24 小时历史保留清理。
- **补充广播组单测**：验证消费到 `sentAt` 早于当前时间超过 10 秒的合法弹幕时仍正常经 Redis Pipeline 发布。

## Capabilities

### New Capabilities

（无）

### Modified Capabilities

- `room-messages`: 更新「本机同房间实时分发」与「房间弹幕面板与恢复」的实时分发与时钟语义，明确广播组不再按 10 秒墙钟新鲜度跳过合法弹幕、由单连接本机单调时钟与双水位队列统一承担实时丢旧保新。

## Impact

- **后端代码与测试**：`backend/liveflow-infrastructure/src/main/java/com/liveflow/infrastructure/message/RoomKafkaConsumerGroupRuntime.java`、`backend/liveflow-api/src/test/java/com/liveflow/infrastructure/message/RoomKafkaRuntimeTest.java`
- **设计文档**：`docs/design/performance/phase4-ws-recovery-simplification-and-heartbeat-fix.md`、`docs/design/room-messages/v2/design.md`、`docs/design/room-messages/v2/event-contract.md`、`docs/design/room-messages/v2/deployment-and-operations.md`
- **协议与存储**：零协议变更、零 DDL 变更
