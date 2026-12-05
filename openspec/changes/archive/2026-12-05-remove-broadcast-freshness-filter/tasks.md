## 1. 移除广播消费组 10 秒墙钟新鲜度过滤

- [x] 1.1 在 `RoomKafkaConsumerGroupRuntime.java` 的 `broadcast()` 方法中移除 `sent.plusSeconds(10).isBefore(now)` 跳过判断并同步更新类/方法注释，保留毒丸单条跳过与 Redis Pipeline 批量发布逻辑。

## 2. 单元测试、全量验证与文档状态同步

- [x] 2.1 在 `RoomKafkaRuntimeTest.java`（或对应广播单测）中补充验证：消费到 `sentAt` 早于当前时间超过 10 秒（例如 15 秒前）的合法弹幕时，广播组仍正常经 Redis Pipeline 发布，不被静默跳过。
- [x] 2.2 执行后端 `./mvnw clean verify`，并同步更新 `docs/design/performance/phase4-ws-recovery-simplification-and-heartbeat-fix.md`、`docs/design/room-messages/v2/design.md`、`docs/design/room-messages/v2/event-contract.md` 与 `docs/design/room-messages/v2/deployment-and-operations.md` 为已实现状态。
