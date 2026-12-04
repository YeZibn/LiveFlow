## Context

详见 `proposal.md` 的背景动机。LiveFlow 弹幕 V2 当前在每个实例内同时运行 Producer、Kafka Streams（4 个 RocksDB Store）、3 个消费组、准入探针、静态集群快照和回执重建任务。现有设计已经允许稀疏历史与乱序按序号插入，MySQL 表结构（`room_messages` 含唯一索引 `uk_room_messages_message_id`、`room_message_history_state` 含 `latest_stored_seq`）完全支持直写模型。

## Goals / Non-Goals

**Goals:**
- 将房间定序前移至业务 Redis（`<env>:liveflow:rooms:seq:{<roomId>}`），使用无锁自愈机制应对 Redis 丢键。
- 写入链路前置预占 Producer 并发名额，在消息未进入 Kafka 前发生同步失败时原子回滚冷却、预约和回执占位，Broker 确认后直接返回含 `messageId`/`roomSeq`/`sentAt` 的 `202 Accepted`。
- 彻底拆除 Kafka Streams、准入探针、静态成员列表、`submissions`/`receipts` 主题、回执消费组与回执重建任务。
- 优化消费与广播路径（可配分区数、广播 Redis Pipeline、脱离 Lettuce Netty EventLoop、单条毒丸跳过、历史清理节流）与前端增量补拉（`afterSeq = max(0, latestSeen - 20)` + `history_progress` 随机抖动）。
- 零 MySQL DDL / Flyway 迁移。

**Non-Goals:**
- 不做跨房间全局有序或绝对连续无空洞序号。
- 不引入额外的死信主题（DLQ），毒丸消息采用结构化日志 + 指标计数后单条跳过。
- 不删除既有的 `room_message_processing_blocks` 表结构。

## Decisions

### 1. Redis 房间定序 + 无锁 MySQL 水位自愈
- **决策**：使用 `<env>:liveflow:rooms:seq:{<roomId>}`（无 TTL，随业务 Redis AOF 持久化）。热路径 `next-room-seq.lua` 仅在 `EXISTS == 1` 时 `INCR`（1 次 RTT）；返回 `-1`（`MISS`）时查 MySQL `RoomHistoryMapper.state(roomId)`，无记录取 `base = 0`，有记录取 `base = latestStoredSeq + sequenceRecoveryGap`（默认 1000），再调用 `init-and-next-room-seq.lua`（`SET KEYS[1] base NX` 后 `INCR KEYS[1]`）。
- **理由**：比分布式锁更简单且零竞态；`+1000` 安全步长避免与 Kafka 在途未落库消息撞号。
- **备选方案**：保留 Kafka Streams 并加 Standby Replica 与持久卷（保留全部 6 层运维复杂度，不采用）；MySQL 事务内定序（破坏实时与历史解耦，不采用）。

### 2. `{userId}` 同槽三键原子预约、确认与回滚
- **决策**：冷却键、预约键、回执键均位于 `{<userId>}` 同槽。
  - `claim-message.lua` 一次原子写入：10s 冷却 + `PENDING` 预约（含预生成 `messageId`）+ `pending` 回执键。
  - `rollback-claim.lua` 在定序/序列化/同步发送失败时，校验 `submissionId` 与 `leaseId` 后原子删除三键。
  - `confirm-message.lua` 在 Broker 确认后于独立回调执行器（虚拟线程）中执行，原子更新预约为 `ACCEPTED`、回执为 `accepted`（含 `roomSeq`、`sentAt`）。
- **理由**：解决旧版 `claim` 后同步发布失败锁死 30 分钟的 bug；脱离 Kafka Sender I/O 线程消除熔断器锁竞争。

### 3. `PENDING` 回执 MySQL 唯一索引兜底
- **决策**：砍掉 `receipts` 主题和回执重建任务。`GET /submissions/{submissionId}` 查 Redis 回执键：命中 `accepted` 直接返回；命中 `pending` 时用其中的 `messageId` 调用新增的 `RoomHistoryMapper.findByMessageId(roomId, messageId)`（复用 `uk_room_messages_message_id`），若已落库返回 `accepted` 并尽力回写 Redis。
- **理由**：零额外主题、零 20 秒超时死循环任务，且 100% 保留不确定态可查语义。

### 4. 消费广播与前端补拉加固
- **决策**：
  - `RoomMessageTopology` 分区数改为可配 `liveflow.room-messages.v2.partitions`（默认 6）。
  - 广播组跳过 >10s 积压消息后用 Redis Pipeline 批量 `PUBLISH`；`RedisRoomMessageBroadcast` 改用虚拟线程执行器替代 `Runnable::run`，脱离 Lettuce Netty EventLoop。
  - 广播组与历史组遇到无法解码的单条毒丸消息记录日志与 `liveflow.room.messages.poison` 指标后单条跳过。
  - `RoomHistoryService.clean()` 每删 500 行休眠 50ms 节流。
  - `useRoomMessages.ts` 收到 `202` 即完结发送；重连/`resync_required`/`history_progress` 使用 `afterSeq = max(0, latestSeen - 20)` 增量补拉（最多 5 页，超出重置最近 100 条），`history_progress` 增加 `0–1500ms` 随机抖动。

## Risks / Trade-offs

- **[序号空洞与毫秒级乱序]** Broker 失败会留下空洞，并发发送可能 6 先于 5 入队 → 缓解：MySQL `RoomHistoryService` 与前端均已支持稀疏序号和按序插入，增量补拉回退 20 条窗口捞回迟到弹幕。
- **[广播 Pipeline 批次中途失败]** Pipeline 失败重试可能产生重复广播 → 缓解：客户端按 `messageId`/`roomSeq` 幂等去重，用户无感知。
- **[202 响应契约变更]** `status` 从 `queued` 变为 `accepted` 并增加正式字段 → 缓解：前后端成对发布。

## Migration Plan

1. 暂停旧版写入（`LIVEFLOW_ROOM_MESSAGES_ACCEPTING=false`），等待旧 Streams 与 `history` 组排空 `submissions`/`accepted`/`receipts`。
2. 停止旧版进程，成对部署新版后端与 Vue 前端并恢复 `ACCEPTING=true`（无需 DDL 迁移，也无需手工预热 Redis 序号键）。
3. 观察稳定后删除旧 `submissions`、`receipts` 及 Streams Changelog 主题。
