## 1. Core 领域模型、端口与编排 (`liveflow-core`)

- [x] 1.1 更新 `RoomEvents` 与 `RoomMessagePorts`：扩展 `Queued` / 预约模型携带 `messageId`、`roomSeq`、`sentAt`，移除提交命令与分区准入检查端口，新增 Producer 并发名额预占、房间定序端口及预约回滚端口
- [x] 1.2 扩展 `RoomHistoryMapper`（新增按 `roomId` + `messageId` 查询历史记录的只读方法，复用 `uk_room_messages_message_id`）及 `RoomHistoryService`（暴露房间最大落库序号读取、`findByMessageId` 兜底查询，并为 `clean()` 增加每批 500 条后的 50ms 节流）
- [x] 1.3 重构 `RoomMessageService`：实现「熔断许可 → 查已有绑定 → 查房与显示名 → 预占 Producer 名额 → Redis 预约 → Redis 定序（失败回滚）→ 直写 `accepted`（同步失败回滚、Broker 确认写回 `ACCEPTED`）」全链路，并在 `receipt()` 中实现 Redis `pending` 态反查 MySQL 兜底

## 2. Redis Lua 脚本与房间定序存储 (`liveflow-infrastructure`)

- [x] 2.1 更新 `claim-message.lua` 与 `confirm-message.lua`，在 `{userId}` 同槽内原子管理冷却键、预约键与回执索引键；新增 `rollback-claim.lua` 实现同步未发送失败的原子回滚，删除 `project-receipt.lua`
- [x] 2.2 新增 `next-room-seq.lua` 与 `init-and-next-room-seq.lua`，在 `RedisMessageState` 中实现房间序号热路径 `INCR` 以及键缺失时基于 MySQL `latest_stored_seq + sequenceRecoveryGap` 的无锁 `SET NX` + `INCR` 自愈

## 3. Kafka 直写、双消费组与广播重构 (`liveflow-infrastructure`)

- [x] 3.1 更新 `RoomMessageTopology` 与 `RoomKafkaSettings`：将 `accepted` 分区数改为可配置项 `liveflow.room-messages.v2.partitions`（默认 6），新增 `sequence-recovery-gap`（默认 1000），移除 Streams 目录、静态成员列表与准入快照配置
- [x] 3.2 重构 `RoomKafkaProducer`：支持前置预占并发名额、幂等直写 `accepted` 主题，并将异步确认回调派发至独立虚拟线程执行器脱离 Kafka Sender I/O 线程
- [x] 3.3 重构 `RoomKafkaConsumerGroupRuntime`、`RoomKafkaMaintenanceScheduler` 与 `RoomKafkaRuntime`：仅保留 `broadcast` 与 `history` 两个消费组及历史清理任务；广播组使用 Redis Pipeline 批量 `PUBLISH`；两组对无法解码的单条毒丸消息记录结构化日志与 `liveflow.room.messages.poison` 指标后单条跳过；删除 `RoomMessageProcessor`、`RoomKafkaStreamsRuntime`、`RoomStreamsConsumer`、`RoomAdmissionProbe`、`RoomAdmissionStatus`、`RoomMessageInstance` 及 `kafka-streams` 无用依赖（如不再使用）
- [x] 3.4 更新 `RedisRoomMessageBroadcast`，将监听容器派发执行器从 `Runnable::run` 改为独立虚拟线程执行器，避免阻塞 Lettuce Netty EventLoop

## 4. API 契约与配置更新 (`liveflow-api`)

- [x] 4.1 更新 `RoomMessageController`：`202 Accepted` 响应升级为 `status: "accepted"` 并直接返回 `submissionId`、`messageId`、`roomSeq`、`sentAt`、`receiptExpiresAt`
- [x] 4.2 更新 `application.yaml` 与 `application-local.yaml`：新增 `partitions` 与 `sequence-recovery-gap`，清理已移除的 Streams、准入快照与 `cluster-member-ids` 配置

## 5. 前端发送与增量补拉改造 (`frontend`)

- [x] 5.1 更新 `frontend/src/room/roomMessagesClient.ts`：适配 `202` 新响应字段（`status: "accepted"`、`messageId`、`roomSeq`、`sentAt`）
- [x] 5.2 更新 `frontend/src/room/useRoomMessages.ts`：收到 `202` 直接确认发送完成、停止常规回执轮询（仅 `MESSAGE_SUBMISSION_UNKNOWN` 保留回执查询）；将重连、`resync_required` 与 `history_progress` 补拉切换为 `afterSeq = max(0, latestSeen - 20)` 增量范围查询（最多翻页 5 页，超出重置最近 100 条），并为 `history_progress` 触发增加 `0–1500ms` 随机抖动延迟

## 6. 测试更新与全量验证

- [x] 6.1 更新并补充后端单元测试（`RoomMessageServiceTest`、`RoomMessageControllerTest`、`RoomKafkaRuntimeTest` 及新增 Redis 定序自愈与同步回滚单元测试）
- [x] 6.2 更新并运行 `AuthIntegrationTest` 中的弹幕端到端用例（覆盖 `202` 直接返回序号、同步失败回滚、Redis 序号键丢失自愈、`PENDING` 回执反查 MySQL 兜底及单条毒丸跳过）
- [x] 6.3 执行后端 `(cd backend && ./mvnw clean verify)` 与前端 `(cd frontend && npm run build)` 确认编译、类型检查与测试全部通过
