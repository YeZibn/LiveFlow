## Why

`RoomKafkaProducer` 当前将单实例在途生产并发上限硬编码为 `Semaphore(256)`，无法按部署环境的机器规格、Kafka 延迟和突发写入特征动态调整。鉴于弹幕发送接口采用异步 Servlet（`CompletableFuture`），保留前置并发名额隔离仍是防止 Kafka 抖动期间积压缓冲与误扣用户 10 秒冷却的关键保护，但将默认值提升至 `1024` 并配置化，可在保持单实例内存开销可控（约 1 MB 量级）的同时显著提升突发并发吸收能力。

## What Changes

- 在 `RoomKafkaSettings` 中新增 `liveflow.room-messages.v2.max-in-flight` 配置项（默认 `1024`），启动时校验其必须为正整数（`>= 1`），非法值直接拒绝启动。
- 在 `application.yaml` 中显式声明 `liveflow.room-messages.v2.max-in-flight: ${LIVEFLOW_ROOM_MESSAGES_MAX_IN_FLIGHT:1024}`。
- 将 `RoomKafkaProducer` 的并发限流信号量从硬编码 `new Semaphore(256)` 改为基于 `settings.maxInFlight` 初始化，保留既有的非阻塞 `tryAcquire()` 拒绝与 `PublishSlot` 幂等释放语义。
- 更新 `RoomKafkaRuntimeTest`，补充对配置化在途并发上限、非法配置校验及默认 `1024` 上限行为的单元测试。
- 实现完成后同步更新 `docs/design/room-messages/v2/deployment-and-operations.md` 中“当前代码实现为硬编码 256 / 待代码接入”的状态标注。

## Capabilities

### New Capabilities

（无新增能力）

### Modified Capabilities

- `room-messages`: 明确单实例 Kafka 生产者前置在途并发名额上限通过 `liveflow.room-messages.v2.max-in-flight` 配置（默认 `1024`，正整数校验），超限时在进入 Redis 预约前非阻塞拒绝并返回 `503 ROOM_MESSAGES_UNAVAILABLE`。

## Impact

- **后端配置与基础设施（`liveflow-infrastructure` / `liveflow-api`）**：`RoomKafkaSettings`、`RoomKafkaProducer`、`application.yaml`。
- **测试（`liveflow-api`）**：`RoomKafkaRuntimeTest` 及涉及 `RoomKafkaSettings` 构造参数的测试代码。
- **设计文档**：`docs/design/room-messages/v2/deployment-and-operations.md`（已在提案前更新目标方案，实现落地后同步已实现状态）。
- **外部 API / 数据库 / Kafka 契约**：无接口契约变化、无数据库迁移、无 Kafka Topic 变更。
