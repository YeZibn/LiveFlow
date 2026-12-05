# 直播间弹幕 V2 消息队列设计

> 状态：单主题直写与双消费组架构为**已确认（目标方案，待代码实现）**，移除原 `submissions` / `receipts` 主题与 Kafka Streams 拓扑。

## Topic 和消费组

| Topic | Key | 生产者与消费者 | 数据生命周期 |
| --- | --- | --- | --- |
| `liveflow.room-message.accepted.v1` | `roomId` | MVC 发送服务直写，广播组、历史组各自独立消费 | 初始保留 72 小时，按时间清理 |

广播与历史的固定 Group ID 分别为 `liveflow-room-message-broadcast-v1`、`liveflow-room-message-history-v1`。两组独立推进进度，多实例部署或动态扩缩容时同职责共用相同 Group ID。

`accepted` 主题分区数通过配置项 `liveflow.room-messages.v2.partitions` 指定（默认 `6` 兼容存量环境，新环境可按并发需求配置为 `12`、`24` 等），以规范小写房间 UUID UTF-8 字节作为消息 Key，保证同一房间落入同一分区。 [运行参数](deployment-and-operations.md#初始参数)

## 事件格式

Kafka Value 采用 UTF-8 JSON，字段名使用小驼峰。时间为三位小数秒的 UTC ISO 8601。账号 ID 与房间序号使用十进制字符串，UUID 使用标准小写格式。`schemaVersion` 为整数 `1`。可选字段可增量添加，改变字段语义时升级 Topic 契约。

### 正式弹幕事件

| 字段 | 语义 |
| --- | --- |
| `schemaVersion` | 事件结构版本，固定为 `1` |
| `roomId`、`roomSeq` | 房间 UUID 和 Redis 入口分配的正整数递增序号，消息排序以此为准 |
| `messageId` | 发送入口首次预约时生成的标准小写 UUID v4，消费重放时沿用原值 |
| `userId` | 仅供内部持久化的发送账号 ID |
| `senderName`、`content` | 发送时捕获的显示名快照和规范化纯文本正文 |
| `sentAt` | 入口受理的 UTC 时间 |

```json
{
  "schemaVersion": 1,
  "roomId": "7ea8af2a-721f-4f2a-8ff5-03e2fd31ee3c",
  "roomSeq": "41",
  "messageId": "967b8ca4-0d7d-4656-b0aa-3dfaec51589e",
  "userId": "42",
  "senderName": "小叶",
  "content": "LiveFlow",
  "sentAt": "2026-11-24T08:30:00.123Z"
}
```

## 生产和确认

1. 入口在进入 Redis 预约前预占本机 Producer 并发名额并检查停写标志。获准的新预约在 Redis 完成预约（`{userId}` 槽）和房间定序（`{roomId}` 槽）后，最多调用一次 `producer.send()` 直写 `accepted` 主题。
2. Producer 启用 `enable.idempotence=true` 和 `acks=all`。生产环境业务 Topic 使用 3 副本、`min.insync.replicas=2` 和 `unclean.leader.election.enable=false`。
3. 异步发送回调到达后，Producer 立即将结果派发至**独立回调执行器**（如虚拟线程），再执行熔断器状态回报与 Redis `confirm-message.lua` 写回，避免在单一 Kafka Sender I/O 线程上产生锁竞争或阻塞网络发送。
4. 若在消息未交给 Kafka 发送前发生同步失败（定序失败、序列化失败或停写），调用方执行 `rollback-claim.lua` 撤销冷却、预约与回执占位并返回 `503 ROOM_MESSAGES_UNAVAILABLE`。Broker 确认后返回 `202 Accepted`（含 `messageId`、`roomSeq`、`sentAt`）；Broker 失败或 HTTP 3 秒超时返回 `503 MESSAGE_SUBMISSION_UNKNOWN`，由回执接口兜底查询。 [Redis 预约与回滚](storage.md#账号额度和提交绑定) · [Kafka Producer 配置](https://kafka.apache.org/43/configuration/producer-configs/)

## 多实例消费与接管

所有应用实例地位完全对等，无需维护静态成员列表（`cluster-member-ids`）或分区准入快照。实例增减或异常退出时，Kafka 经典消费组协议自动重新分配广播组与历史组的分区，接任实例从已提交 offset 恢复。交接过程中若外部副作用已发生而 offset 尚未提交，由 MySQL 双键幂等校验和客户端 `messageId`/`roomSeq` 去重保证最终一致。

## 两个输出消费组

| 消费组 | 确认点 | 失败、重放与毒丸隔离 |
| --- | --- | --- |
| 广播（`broadcast`） | 按分区拉取一批事件，对全部解码成功的有效事件使用 **Redis Pipeline** 批量发布到对应房间频道（不再按跨机墙钟执行 10 秒过滤，由下游 WS 出站队列单点收口背压），确认批次完成后提交末尾之后的 offset。 | Redis 管道发布失败时保留未确认位置，暂停分区并退避重试。单条无法解码或版本不支持的毒丸消息记录结构化错误日志与 `liveflow.room.messages.poison` 指标后单条跳过，不阻断同分区其余消息。 |
| 历史（`history`） | 同一分区按 offset 顺序裁决一批有效事件。可写记录与房间最大落库序号同 MySQL 事务提交后，才提交该批末尾之后的 Kafka offset。 | 允许序号空洞、毫秒级乱序与保留期内迟到补写；重复事件幂等跳过，单条键冲突或反序列化毒丸仅记录日志与指标后单条跳过，不阻断同分区其他房间。数据库事务结果不明时保留原位置重放。 [历史事务](database.md#历史写入和水位) |

两个消费组均关闭自动提交，消费者会话超时 10 秒、心跳 2 秒，停机时主动离组以缩短交接耗时。
