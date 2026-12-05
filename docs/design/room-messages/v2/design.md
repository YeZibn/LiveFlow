# 直播间弹幕 V2 设计

> 当前版本已采用 Redis 入口定序与 Kafka 幂等直写。下一阶段的主动回看、序号故障恢复、回执收敛与消费者重建见 [弹幕回看与故障恢复设计](history-and-recovery.md)，方案已确认，待实现和验收。

弹幕账号冷却和发送熔断由保护模块定义。三实例共用 Redis 账号冷却，每个实例各自维护发送熔断状态。 [业务规则与熔断范围](../../resilience/design.md) · [发布与切换](../../resilience/deployment-and-operations.md#发布与回退)

## 背景、目标与范围

V1 在 JVM 内完成弹幕受理、短期去重和本机广播。V2 由 Redis 在 HTTP 入口完成原子预约、账号冷却与房间定序，通过幂等 Kafka Producer 直接写入正式弹幕 Topic，再由广播消费组经 Redis Pub/Sub 转发实时事件、由历史消费组批量持久化到 MySQL。任意实例均可无状态处理 HTTP 和 WebSocket，动态扩缩容不依赖静态成员列表。 [V1 设计](../design.md) · [部署与运行](deployment-and-operations.md)

多份相同的 Spring Boot 应用使用同源代理与共享 Kafka、Redis、MySQL。每份应用运行 MVC、WebSocket、Kafka Producer、广播/历史两个消费组及历史清理维护任务。接入和后台独立部署、Redis Cluster、MySQL 历史分库分表留待后续阶段。

系统接受极端生产失败时的序号空洞以及毫秒级并发窗口内的乱序到达。历史写入允许缺号和迟到补写，可判定的冲突和毒丸消息均仅隔离单条，同房间与同分区其余有效消息继续落库。同房间弹幕按序号排序。客户端维护最多 50 条的实时窗口，主动上翻或点击「查看历史」时才读取仍在保留期内的已落库弹幕。 [历史写入规则](database.md#历史写入和水位) · [历史查询](api.md#查询历史)

## 整体设计

```mermaid
flowchart LR
    Vue["Vue 客户端"] --> Proxy["同源反向代理"]
    Proxy --> MVC["任意实例的 Spring MVC"]
    Proxy --> Socket["各实例各自持有 WebSocket"]
    MVC --> Gate["Resilience4j 熔断 + Producer 并发名额"]
    Gate --> Claim["Redis 原子预约与 10s 冷却 ({userId})"]
    Claim --> Seq["Redis 房间原子定序 ({roomId})"]
    Seq --> Events["Kafka 正式弹幕 Topic (accepted)"]
    Events --> Relay["广播消费组 (Redis Pipeline)"]
    Relay --> Channel["Redis 房间频道 → 专用线程池"]
    Channel --> Socket
    Socket --> Vue
    Events --> History["历史消费组 (MySQL 批量事务)"]
    History --> Database["MySQL 历史与落库进度"]
    Database -. "PENDING 回执兜底" .-> MVC
    Database --> Vue
```

| 参与方 | 职责 |
| --- | --- |
| Vue 房间页 | 管理发送草稿和不确定态回执查询，就绪后接收实时帧，主动回看时按 `beforeSeq` 和数据库游标翻页。 |
| 同源反向代理 | 对外提供 Vue、`/api` 和 `/ws`，在可用实例间分配新请求和 WebSocket 握手。 |
| `liveflow-api` | 提供 Spring MVC 接口和 WebSocket，使用可信会话身份，按房间管理连接、微批合包、分级背压与优先心跳。 |
| `liveflow-core` | 维护输入校验、发送者显示名、发送编排与同步回滚、回执兜底查询、历史查询及写入事务。业务依赖通过接口承接。 |
| `liveflow-infrastructure` | 适配 Kafka 幂等 Producer、广播与历史两个消费组、Redis Lua（预约/确认/回滚/定序）、房间频道分发和历史清理任务。 |
| Kafka | 仅维护正式弹幕 Topic（`accepted`，分区数可配置）。同一房间的消息按 `roomId` 路由到同一分区。 |
| Redis 与 JVM | Redis 保存鉴权状态、预约与回执索引、账号冷却、房间持久序号计数器并向当前订阅者广播。JVM 保存熔断器、实际连接、有界队列和房间订阅关系。 |
| MySQL | 保存历史事件与房间最大落库序号，并在 Redis 序号受控恢复时提供已落库水位，在 `PENDING` 回执查询时提供唯一键反查兜底。 |

### 多实例间的分工

任意实例都可以签发和兑换 Ticket、提交弹幕及查询回执和历史，不再需要静态成员列表（`cluster-member-ids`）或分区准入探针。Kafka 在实例间自动分配广播与历史两个消费组的分区；同一房间仍由一个分区处理。实时广播消费组使用 Redis Pipeline 将批次事件发布到 Redis 房间频道，各实例在独立执行器中分发到有本机观众的房间连接。代理无需为用户、房间或会话固定上游。一个用户可在 A 申请 Ticket、经 B 建立连接、向 C 发送弹幕。共享 Redis 保证一次性 Ticket、全局账号冷却、房间序号递增与预约幂等。 [接口设计](api.md) · [多实例消费与接管](event-contract.md#多实例消费与接管)

Ticket 签发、WebSocket 兑票、发送和历史共用房间模块的存在性判断。缓存启用后，这些入口可以跨实例复用同一房间的查库结果。历史仍在 MySQL 快照内读取水位和消息页，回执先查业务 Redis，处于 `PENDING` 时按 `messageId` 反查 MySQL 唯一索引兜底。 [房间存在性缓存](../../room/storage.md) · [调用契约](api.md#房间存在性判定)

### Kafka 运行时结构

移除 Kafka Streams（`RoomKafkaStreamsRuntime`、`RoomMessageProcessor`、`RoomStreamsConsumer`）、准入探针（`RoomAdmissionProbe`、`RoomAdmissionStatus`、`RoomMessageInstance`）及回执消费组与重建任务后，`liveflow-infrastructure` 的弹幕包精简为以下组件，各实例运行同一套对等组件：

| 组件 | 职责与依赖 |
| --- | --- |
| `RoomKafkaProducer` | 实现 `RoomMessagePorts.Producer` 的并发名额预占（`tryAcquireSlot`）和幂等发布（`publish(accepted)`）。前置检查停写状态与在途名额，Broker 确认完成后切换到独立回调执行器回报结果，不阻塞 Kafka Sender I/O 线程。 |
| `RoomKafkaConsumerGroupRuntime` | 管理广播、历史两个正式消费组。复用 `RoomKafkaConsumer` 的拉取、位点确认和分区暂停。暂时性退出后分别退避重建。广播组使用 Redis Pipeline 批量发布；历史组批量事务落库并对单条毒丸消息记录指标后跳过。 |
| `RoomKafkaMaintenanceScheduler` | 仅保留历史过期清理定时任务，沿用 Redis 维护租约，每批删除 500 条后增加短间隔节流避免打高 MySQL IOPS。 |
| `RoomKafkaRuntime` | 唯一的 Kafka 生命周期协调器。使用 `RoomMessageTopology` 创建或校验可配分区数的 `accepted` Topic，统一管理 Producer、两消费组和维护任务的启停与优雅排空。 |

| 范围 | 本轮影响 |
| --- | --- |
| 对外接口 | `POST /messages` 的 `202` 响应升级为 `status: "accepted"` 并直接携带 `messageId`、`roomSeq`、`sentAt`；历史与 WebSocket 协议路径不变。 [接口设计](api.md) |
| MySQL | 复用既有 `room_messages` 与 `room_message_history_state`，新增按 `message_id` 查询语句（复用现有唯一索引），**零 DDL / Flyway 迁移**。 [数据库设计](database.md) |
| Redis | 新增房间序号键 `<env>:liveflow:rooms:seq:{<roomId>}` 及 `next-room-seq.lua`、`cache-accepted-receipt.lua`、`rollback-claim.lua`；移除运行快照、回执重建标记与 `project-receipt.lua`。 [Redis 设计](storage.md) |
| Kafka | 仅保留可配分区数的 `accepted` 主题及广播、历史两个消费组；移除 `submissions`、`receipts` 主题及 Streams 内部状态主题。 [消息队列设计](event-contract.md) |
| 配置与指标 | 新增 `liveflow.room-messages.v2.partitions` 及毒丸、消费者状态指标；移除 Streams 目录、静态成员列表与准入快照配置。 [运行参数](deployment-and-operations.md#初始参数) |

## 端到端流程

### 提交、定序与回滚

1. Vue 为一次发送固定正文和 `clientMessageId`，使用 Session Cookie、页面会话标识和 CSRF 发起一次 POST。后端规范化正文，取得发送熔断许可、检查房间与发送者显示名，并**前置预占本机 Producer 在途名额**。 [发送接口](api.md#发送弹幕) · [发送熔断](../../resilience/design.md#发送熔断)
2. Redis（`{userId}` 槽）通过 `claim-message.lua` 原子核对幂等与 10 秒账号冷却，写入 `PENDING` 预约键、冷却键和初始 `pending` 回执键（预生成 `messageId`）。 [账号额度和提交绑定](storage.md#账号额度和提交绑定)
3. Redis（`{roomId}` 槽）通过 `next-room-seq.lua` 原子递增房间序号。仅新房间创建事务提交后用 `SET NX` 初始化为 `0`，存量房间缺键时停止发号。若定序、序列化或同步发送在消息未进入 Kafka 前失败，立即执行 `rollback-claim.lua` 释放冷却、预约键与回执键并返回 `503`。 [房间定序与恢复](storage.md#房间序号与受控恢复)
4. 幂等 Producer 将 `Accepted` 事件直写 `accepted` 主题。Broker 确认后在独立回调线程执行 `confirm-message.lua` 将预约键与回执键置为 `accepted`（含 `roomSeq`、`sentAt`），HTTP 返回 `202 Accepted`（直接携带 `messageId`、`roomSeq`、`sentAt`）。若 Broker 失败或 HTTP 3 秒超时，保留 `PENDING` 并返回 `503 MESSAGE_SUBMISSION_UNKNOWN`，用户可通过回执接口查询（Redis `pending` 时按 `messageId` 反查 MySQL 兜底）。 [生产和确认](event-contract.md#生产和确认)

### 广播与历史

1. 广播组对有效事件使用 Redis Pipeline 批量发布到各房间频道（已移除原 `10s` 跨机墙钟新鲜度过滤，由下游 WS 出站队列基于本机单调时钟与 `100 / 50 / 2s` 双水位单点收口丢旧保新，见 [第四阶段 3.3 节](../../performance/phase4-ws-recovery-simplification-and-heartbeat-fix.md)）。各实例的 Redis 订阅监听将消息交给独立执行器（不占用 Netty EventLoop），经房间串行调度排入各连接有界队列。 [频道与订阅](storage.md#房间频道与订阅) · [连接资源](storage.md#jvm-连接资源)
2. 历史组独立读取 `accepted` 主题，按分区批量提交 MySQL。允许序号缺口和迟到补写，重复事件幂等跳过，单条键冲突或反序列化毒丸仅记录日志与指标后跳过，不阻断同分区其他消息。历史记录和最大落库序号同事务提交后再确认 Kafka offset。 [历史写入与进度](database.md#历史写入和水位)
3. 历史与实时复用 `messageId`、`roomSeq`、`senderName`、`content` 和 `sentAt`。同一房间按 `roomSeq` 排序，`sentAt` 用于本地秒级展示。 [弹幕字段](api.md#弹幕数据)

### 进房、实时窗口与回看

1. 申请一次性 Ticket 建立 WebSocket。收到 `ready` 后开始接收实时弹幕，刷新、新进房、重连或订阅恢复均不自动查询历史。观众主动上翻或点击「查看历史」时，按当前实时窗口上界读取首屏，后续使用数据库游标。 [接收协议](api.md#websocket-接收协议) · [主动回看](api.md#前端合并与恢复)
2. 向上滚动进入回看与「查看新消息」交互沿用 `beforeSeq` 分页规则，可逐页访问 MySQL 保留的 24 小时历史。 [回看操作](api.md#向上加载更早的弹幕)

## 异常、并发与恢复

| 场景 | 系统行为 |
| --- | --- |
| 发送熔断、本机停写或 Producer 名额已满 | 在进入 Redis 预约前直接返回 `503`，不占用账号冷却也不建立预约。 |
| 定序阶段依赖失败或 Producer 未发送即同步失败 | 执行 `rollback-claim.lua` 原子撤销本次冷却、预约和回执占位，用户可立即重试。 |
| 发送超时或 Broker 确认结果不明 | 保留 `PENDING` 并返回 `503 MESSAGE_SUBMISSION_UNKNOWN`（附 `submissionId`）；回执接口查到 `pending` 时按 `messageId` 反查 MySQL 唯一索引兜底。 |
| Redis 房间序号键因故障重启丢失 | 拒绝该房间发号。停写后核对已受理记录及 MySQL 水位，再安装并验证安全恢复值。 |
| 并发发送出现毫秒级乱序或发送失败产生空洞 | 实时列表按 `roomSeq` 升序插入，MySQL 历史允许缺号与迟到补写；在线偶发漏收不自动追查，主动回看可读取 MySQL 中已落库的记录。 |
| `accepted` 主题出现无法解码的单条毒丸消息 | 广播组与历史组均记录错误日志与指标后单条跳过，不阻断同分区其余房间推进。 |
| 单个应用实例下线或动态扩缩容 | 无需修改静态成员配置，Kafka 自动重新平衡广播与历史分区，受影响观众重连后继续接收实时帧。 |

## 专业文档

| 内容 | 定义 |
| --- | --- |
| HTTP、回执、WebSocket、历史分页、前端合并和滚动 | [接口设计](api.md) |
| MySQL 表、索引、事务、历史分页与保留 | [数据库设计](database.md) |
| Kafka Topic、事件结构、事务、消费与顺序 | [消息队列设计](event-contract.md) |
| Redis Key、TTL、Lua、Pub/Sub 与连接队列 | [Redis 与本机状态设计](storage.md) |
| 本地拓扑、参数、容量、发布和故障处置 | [部署与运行设计](deployment-and-operations.md) |
