## Why

当前弹幕 V2 分发链路采用「`submissions` 主题 → Kafka Streams（4 个 RocksDB Store）→ `accepted` / `receipts` 主题 → 3 个消费组」，并配套准入探针、8 秒交接快照、静态成员表和 20 秒硬超时回执重建任务。这套架构存在多项结构性缺陷（Streams 异常触发 `SHUTDOWN_CLIENT` 停机、重启重建超交接窗口全分区拒写、单分区 250 msg/s 清理上限、准入探针共享 poll 误杀健康分区、回执重建死循环、静态成员表阻碍扩缩容），同时伴随预约后同步失败无回滚、广播占用 Netty EventLoop 与前端历史补拉惊群问题。将房间定序前移到 Redis 并通过幂等 Producer 直写 `accepted` 主题，可从根本上消除上述缺陷并大幅精简系统复杂度。

## What Changes

- **BREAKING**：`POST /api/v1/rooms/{roomId}/messages` 的 `202 Accepted` 响应升级为 `status: "accepted"`，并直接返回 `messageId`、`roomSeq` 与 `sentAt`（保留 `submissionId`、`receiptExpiresAt`）；前端收到 `202` 即确认发送成功，不再常规轮询回执。
- **BREAKING**：移除 Kafka Streams 定序拓扑（`RoomKafkaStreamsRuntime`、`RoomMessageProcessor`、`RoomStreamsConsumer`）、`submissions` 与 `receipts` 主题、`receipt` 消费组、回执重建任务、准入探针与静态成员列表（`RoomAdmissionProbe`、`RoomAdmissionStatus`、`RoomMessageInstance`、`cluster-member-ids`）。
- 新增 Redis 房间原子定序（`<env>:liveflow:rooms:seq:{<roomId>}` 无 TTL、`next-room-seq.lua` 热路径 `INCR`，键缺失时按 MySQL `latest_stored_seq + 1000` 无锁 `SET NX` + `INCR` 自愈）。
- 写入链路前置预占本机 Producer 并发名额，并在消息未交给 Kafka 前发生同步失败（如定序失败或序列化失败）时通过 `rollback-claim.lua` 原子回滚冷却、预约与回执占位；异步 Broker 回调脱离 Kafka Sender I/O 线程执行。
- `GET /api/v1/rooms/{roomId}/messages/submissions/{submissionId}` 改为读取 Redis 同槽回执索引，并在 `pending` 态按 `messageId` 反查 MySQL `room_messages` 唯一索引兜底（零 DDL 变更）。
- `accepted` 主题分区数改为可配置（默认 6）；广播消费组采用 Redis Pipeline 批量发布，房间监听派发脱离 Lettuce Netty EventLoop；广播与历史消费组对无法解码的单条毒丸消息记录指标后单条跳过；历史过期清理增加每批短休眠节流。
- 前端重连、`resync_required` 与 `history_progress` 改用 `afterSeq = max(0, latestSeen - 20)` 增量范围补拉（覆盖毫秒级乱序窗口，超长断线回退最近 100 条），`history_progress` 触发增加 `0–1500ms` 随机抖动消除 DB 惊群。

## Capabilities

### New Capabilities

### Modified Capabilities
- `room-messages`: 切换为 Redis 入口定序与 Kafka `accepted` 幂等直写，升级 `202` 响应与 `PENDING` 回执 MySQL 兜底契约，增加同步失败回滚、Redis 序号丢键自愈、单条毒丸跳过、可配分区与前端增量补拉防惊群要求，移除 Kafka Streams 准入探针与静态成员列表约束。

## Impact

- **Backend (`liveflow-core`)**：更新 `RoomEvents`、`RoomMessagePorts`、`RoomMessageService`、`RoomHistoryMapper`（新增按 `messageId` 查询）与 `RoomHistoryService`（清理节流）。
- **Backend (`liveflow-infrastructure`)**：重构 `RedisMessageState`（新增 `rollback-claim.lua`、`next-room-seq.lua`、`init-and-next-room-seq.lua`），简化 `RoomMessageTopology`、`RoomKafkaProducer`、`RoomKafkaConsumerGroupRuntime`、`RoomKafkaMaintenanceScheduler`、`RoomKafkaRuntime`；改造 `RedisRoomMessageBroadcast` 执行器；删除 Streams、准入探针与回执重建相关类及 `project-receipt.lua`。
- **Backend (`liveflow-api`)**：更新 `RoomMessageController`、`application.yaml` 及单元/集成测试。
- **Frontend (`frontend/src/room/`)**：更新 `roomMessagesClient.ts`、`useRoomMessages.ts`（简化 `202` 发送态、接入 `afterSeq` 增量补拉与 `history_progress` 随机抖动）。
- **MySQL / Docs**：复用现有 `room_messages` 与 `room_message_history_state` 索引，**零 DDL / Flyway 迁移**；已同步更新 `docs/design/room-messages/v2/` 全部 6 份设计文档。
