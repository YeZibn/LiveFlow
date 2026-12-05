# 直播间弹幕 V2 Redis 与本机状态设计

> 状态：房间定序键、同步失败回滚脚本与回执兜底方案为**已确认（目标方案，待代码实现）**。

## 数据归属

Redis 保存账号当前会话、一次性 Ticket、发送冷却、提交绑定、回执索引、房间序号计数器，并提供房间广播频道与历史清理租约。MySQL 持久化历史弹幕与房间最大落库序号，并在 Redis 序号键丢失时提供自愈基准，在 `PENDING` 回执查询时提供唯一索引反查兜底。JVM 持有发送断路器、WebSocket、房间订阅状态和发送队列。 [发送熔断](../../resilience/design.md#发送熔断) · [现有 Ticket 与会话复查](../storage.md#redis-ticket) · [认证会话](../../auth/session.md)

## 账号额度和提交绑定

`<env>` 为部署环境名。下表中的 `{<userId>}` 与 `{<roomId>}` 为 Redis Cluster 哈希标签。一次 Lua 调用只访问同一哈希槽内的键。冷却以可信账号 ID 为粒度，跨标签页、房间和登录会话共享。 [Redis Cluster 哈希标签](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#hash-tags)

| Key | 类型和值 | 生命周期 |
| --- | --- | --- |
| `<env>:liveflow:rooms:message:{<userId>}:cooldown` | String，开启冷却的预约 `submissionId` | 默认在首次预约许可后 10 秒到期 |
| `<env>:liveflow:rooms:message:{<userId>}:submit:<sessionId>:<roomId>:<clientMessageId>` | Hash，保存 `submissionId`、`leaseId`、`messageId`、`contentHash`、`senderName`、`admittedAtMs`、`phase`（`PENDING`/`ACCEPTED`）、`roomSeq`、`sentAt` | 从首次预约许可起保留 30 分钟，后续读写沿用原绝对截止 |
| `<env>:liveflow:rooms:message:{<userId>}:receipt:<sessionId>:<roomId>:<submissionId>` | String，存放回执 JSON（初始 `pending` 含 `messageId`/`admittedAtMs`/`expiresAt`，确认后更新为 `accepted` 含 `messageId`/`roomSeq`/`sentAt`） | 与预约键同截止，30 分钟自然过期 |
| `<env>:liveflow:rooms:seq:{<roomId>}` | String，房间当前已分配的最大整数序号 | **无 TTL**，随业务 Redis AOF 持久化；丢失时从 MySQL 水位自愈 |

1. **预约（`claim-message.lua`，同 `{<userId>}` 槽）**：在前置检查熔断、房间存在性与 Producer 并发名额后执行。
   - 已有绑定且正文摘要不同 → 返回 `CONFLICT`（`409`）。
   - 已有绑定且 `phase=ACCEPTED` → 只读返回原 `submissionId`、`messageId`、`roomSeq`、`sentAt`（幂等返回 `202`）。
   - 已有绑定且 `phase=PENDING` → 只读返回待确认及原 `submissionId`（`503 MESSAGE_SUBMISSION_UNKNOWN`）。
   - 冷却生效中 → 返回剩余毫秒并拒绝（`429`），不写入任何键。
   - 新绑定 → 原子写入冷却键 + `PENDING` 预约键（含预生成 `messageId`）+ 初始 `pending` 回执键，授予单次发布许可 `leaseId`。
2. **确认（`confirm-message.lua`，同 `{<userId>}` 槽）**：仅在 Kafka Broker 确认后执行，核对 `submissionId` 与 `leaseId` 归属后，原子将预约键置为 `phase=ACCEPTED`（补写 `roomSeq`、`sentAt`）并将回执键更新为 `accepted` JSON。写回失败记录指标，但不影响本次 `202` 返回。
3. **回滚（`rollback-claim.lua`，同 `{<userId>}` 槽）**：仅在消息确定**未交给 Kafka 发送**前发生同步失败（如定序依赖失败、序列化失败或停写）时执行。脚本核对冷却键值为 `submissionId`、预约键的 `submissionId` 与 `leaseId` 匹配且 `phase=PENDING` 后，原子删除冷却键、预约键与回执键，使用户可立即重试而不被锁定 30 分钟。

## 房间序号与丢键自愈

房间序号键 `<env>:liveflow:rooms:seq:{<roomId>}` 位于 `{<roomId>}` 槽，与账号预约分步执行以兼容 Redis Cluster：

1. **热路径（`next-room-seq.lua`）**：若 `EXISTS KEYS[1] == 1`，直接执行 `INCR KEYS[1]` 返回新序号（1 次 Redis RTT）；若键不存在，返回 `-1`（`MISS`），绝不盲目从 `1` 开始递增。
2. **无锁自愈（`MISS` 路径）**：
   - 查询 MySQL `room_message_history_state` 获取该房间的 `latest_stored_seq`：
     - 无状态行（新房间首次发言）→ `base = 0`。
     - 存在状态行 → 视为 Redis 丢键或冷启动，为避免与 Kafka 在途未落库消息冲突，取 **`base = latest_stored_seq + sequenceRecoveryGap`**（默认 `1000`）。
   - 执行 `init-and-next-room-seq.lua`：`SET KEYS[1] base NX` 后立即 `INCR KEYS[1]` 返回新序号。多实例并发自愈时，`NX` 保证只初始化一次，后续 `INCR` 严格递增，零锁零竞态。

## 回执索引与兜底

回执查询 `GET /submissions/{submissionId}` 仅使用可信的账号、会话和房间组装 `receiptKey`：

- Redis 命中 `status=accepted` → 直接返回终态回执。
- Redis 命中 `status=pending`（Broker 确认与 Redis 写回之间进程崩溃，或发送超时场景）→ 使用记录中的 `messageId` 查询 MySQL `room_messages`（走唯一索引 `uk_room_messages_message_id`）：
  - MySQL 已落库 → 返回 `accepted`（含 `roomSeq`、`sentAt`），并尽力回写 Redis 回执键为 `accepted`。
  - MySQL 尚未落库 → 返回 `unconfirmed`。
- Redis 查无记录 → 返回 `unconfirmed`。Redis 或 MySQL 兜底查询异常时返回 `503 ROOM_MESSAGES_UNAVAILABLE`。 [回执接口](api.md#查询提交回执)

## 房间频道与订阅

频道格式为 `<env>:liveflow:rooms:<roomId>:messages:v1`。广播组使用 **Redis Pipeline** 将批次内的正式弹幕转换为 WebSocket `message` 形状后批量发布。环境前缀用于隔离共享 Redis 上的频道。

1. 房间首条本机连接通过 Ticket 鉴权后注册订阅。收到 Redis 订阅确认后，同一房间调度器先为连接排入 `ready`，随后才允许该连接使用实时入队。
2. `RedisRoomMessageBroadcast` 的监听容器使用**独立执行器**（虚拟线程或有界线程池）派发 `RoomSocketHandler.deliver()`，不再使用 `Runnable::run` 占用 Lettuce Netty EventLoop 线程，防止大房间序列化与锁竞争拖慢同一连接上的其他房间。
3. 同房间的连接复用订阅。最后一条连接离开后给予 5 秒取消订阅宽限。引用计数和订阅代次受房间串行状态保护。
4. Redis 订阅中断恢复后向活跃房间发送 `resync_required`，由客户端复用单次 `limit=50` 最近历史快照校准实时窗口（已移除原每 3 秒 `history_progress` 周期轮询与前端多页自动追赶，详见 [第四阶段实时恢复简化与心跳修正设计](../../performance/phase4-ws-recovery-simplification-and-heartbeat-fix.md)）。 [Redis Pub/Sub 投递](https://redis.io/docs/latest/develop/pubsub/#delivery-semantics) · [前端恢复](api.md#前端合并与恢复)

## JVM 连接资源

保留每连接串行写线程（虚拟线程 `writeLoop`）。房间成员、首次订阅及广播入队由同一房间调度顺序保护；连接上限与待认证配额独立计数。每条弹幕在实例内序列化一次，多个连接队列复用同一不可变内容。

每连接出站队列采用**与前端 50 条实时窗口对齐的「丢旧保新」分级背压**（已实现，详见 [第三阶段 WS 丢旧保新分级背压设计](../../performance/phase3-ws-drop-oldest-backpressure.md)）：移除原 `128 KiB` 字节上限，单连接物理帧槽上限 `128` 帧、入队弹幕高水位 `100` 条、丢旧保底 `50` 条、出队滞留阈值 `2` 秒，控制帧（`ready`、`resync_required`、`history_progress`、`Ping`、`error/close`）永不丢弃；仅在容器 `5` 秒阻塞写超时、I/O 异常、心跳超时或不可丢弃控制帧独自撑爆帧槽时强制关闭连接并释放资源。 [运行参数](deployment-and-operations.md#初始参数)

## 维护租约

仅保留历史过期清理任务的短期分布式租约，移除原三实例运行快照键（`runtime:*`）与回执重建标记（`receipt-projection:*`）：

| Redis Key | 数据与生命周期 |
| --- | --- |
| `<env>:liveflow:rooms:message:maintenance:<cluster>:history-cleanup` | 历史清理任务的短期租约，值为本次执行唯一标识，续租与释放用 Lua 校验所有权，限制多实例并发清理。 |
