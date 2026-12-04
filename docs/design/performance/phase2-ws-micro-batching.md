# LiveFlow 第二阶段性能优化设计：WebSocket 热点房间微批合并帧

- **文档状态**：已确认（待实现）
- **基线与拐点证据**：[第一阶段优化对比与 1,500 连接阶梯压测报告](../../benchmarks/three-instance-2026-12-04/comparison-phase1.md)
- **关联设计**：[第一阶段热路径性能优化设计](phase1-hot-path-optimization.md) · [直播间弹幕 V2 设计](../room-messages/v2/design.md)

---

## 1. 背景、目标与范围

### 1.1 背景与实测拐点
第一阶段优化（O1–O5）完成后，三实例读写 QPS 提升 50%–179% 且彻底消除连接池 `503`。但在随后的 **1,500 并发 WebSocket 连接（每实例 500 条）阶梯扇出压测**中，当前「单条弹幕独立下发一帧」的推送模型在 **~1.45 万帧/秒** 处触及单机天花板：
- `900 连接 × 15 条/秒`（13,500 帧/秒）：216,000 / 216,000（100% 交付），0 异常断连；
- `1,500 连接 × 10 条/秒`（15,000 帧/秒）：222,443 / 225,000（98.86%），出现 22 次 `1013` 背压断连，端到端延迟攀升；
- `1,500 连接 × 20 条/秒`（30,000 帧/秒）：触发 1,386 次 `1013 SERVICE_OVERLOAD`（`QUEUE_AGE > 2s`）。

根本原因在于 **1:N 单帧写放大**：每条弹幕都会对房间内所有连接各自触发一次 `synchronized(member)` 入队与一次独立的 Tomcat `socket.sendMessage()` 阻塞写（且 JDK 21 下虚拟线程在 Tomcat 内部 `synchronized` 锁处易发生 Carrier 线程 Pinning）。

### 1.2 优化目标与非目标
- **本阶段目标**：
  1. 在 `RoomSocketHandler` 房间维度引入 **微批合并帧（Micro-Batch Coalescing）**，将短时间窗口（默认 **80 ms**）或定量上限（默认 **20 条**）内到达的同房间弹幕一次性序列化为单个批量帧 `messages` 并共享给所有成员；
  2. 保持**冷房零额外延迟**：稀疏弹幕（距上次推送已超过窗口）首条直接以原单帧 `message` 立即下发，仅在连续弹幕流期间自动合包；
  3. 保持**协议向后兼容**：单条 flush 仍发原 `message` 帧，多条 flush 发新增的 `messages` 批量帧；前端同时兼容两类帧；
  4. 提供配置一键开关（`batch-window-millis=0` 退化为逐条直发）。
- **本阶段非目标**：
  - 不改变 Kafka 生产/消费、Redis Pub/Sub 通道协议与 MySQL 历史存储；
  - 不做弹幕抽样丢弃（仍坚持全量不丢交付）。

### 1.3 验收目标（同环境三实例对比）
在相同本地三实例环境（`18081/18082/18083`，单实例 `-Xmx512m`，6 分区 Kafka，开启 `room-cache`）下：
- **1,500 并发连接 × 35–40 条/秒 × 15 秒**（目标 **52.5 万–60 万次交付**，扇出速率 **≥ 50,000 条/秒**）：交付率 **≥ 99.5%**（目标 100%）、0 重复、0 落库丢失、`1013` 背压断连大幅消除；
- **低负载基线（30 连接稀疏发送）**：保持冷房首条直发，端到端 P50 延迟维持在 **~30 ms** 级别，不因合包引入明显额外等待。

---

## 2. 协议契约扩展（WebSocket 下行帧）

### 2.1 新增批量消息帧 `messages`
在既有单条消息帧 `{"type":"message", ...}` 之外，新增批量消息帧：

```json
{
  "type": "messages",
  "items": [
    {
      "roomSeq": "101",
      "messageId": "904723f2-f788-4079-969c-84c49ff80374",
      "senderName": "观众A",
      "content": "666",
      "sentAt": "2026-12-04T06:30:00.123Z"
    },
    {
      "roomSeq": "102",
      "messageId": "a1234567-89ab-4cde-8f01-23456789abcd",
      "senderName": "观众B",
      "content": "来了来了",
      "sentAt": "2026-12-04T06:30:00.150Z"
    }
  ]
}
```

### 2.2 协议约束
- `type` 固定为 `"messages"`；
- `items` MUST 为非空 JSON 数组（服务端每次 flush 仅在 `items.size() >= 2` 时发 `messages`，`items.size() == 1` 时继续发原 `message` 单帧）；
- `items` 中每条元素的字段与校验规则与 `message` 帧完全一致（`roomSeq` 为正整数十进制字符串、`messageId` 为规范 UUID、`senderName` 非空、`content` 非空、`sentAt` 为 UTC 毫秒 ISO 8601 字符串）；
- `items` 保持服务端从 Redis Pub/Sub 接收的顺序，前端继续沿用 `mergeMessages` 按 `roomSeq` 去重并升序合并。

---

## 3. 详细设计

### 3.1 后端房间级微批缓冲与冷热自适应（`RoomSocketHandler`）

#### 1. `Room` 内部状态扩展
在 [RoomSocketHandler.java](../../../backend/liveflow-api/src/main/java/com/liveflow/api/room/message/RoomSocketHandler.java#L588-L599) 的 `Room` 内部类中新增：
```java
final List<MessageItem> pending = new ArrayList<>();
long batchOpenedAt;
long lastFlushedAt;
```
其中 `MessageItem` 为不带 `type` 字段的消息载体：`record MessageItem(String roomSeq, UUID messageId, String senderName, String content, String sentAt) {}`，以及批量帧封装：`record BatchMessageFrame(String type, List<MessageItem> items) {}`。

#### 2. `deliver(Room room, Message message)` 冷热自适应逻辑
```text
收到 Redis Pub/Sub 弹幕消息 -> 转换 MessageItem：
  获取 synchronized (room):
    1. 若房间已失效、retiring、未 ready 或已 stopped，直接丢弃返回。
    2. 若 batchWindowNanos == 0（关闭合包）：
       直接序列化单帧 message 并向所有 READY 成员 offer，更新 lastFlushedAt，返回。
    3. 冷房直发判定：
       若 pending.isEmpty() 且 (now - room.lastFlushedAt >= batchWindowNanos)：
         说明当前房间处于稀疏状态，直接序列化单帧 message 向所有 READY 成员 offer，
         设置 room.lastFlushedAt = now，返回（0 额外等待延迟）。
    4. 连续流合包路径：
       若 pending.isEmpty()，记录 room.batchOpenedAt = now；
       pending.add(item)；
       若 pending.size() >= batchMaxSize（默认 20）：
         立即调用 flushLocked(room, now) 提前下发。
```

#### 3. 定时窗口驱动 `flushBatches()`
- 现有 `maintain()` 周期为 `250 ms`，粒度过粗，不适合驱动 `80 ms` 微批窗口。
- 新增轻量定时任务 `@Scheduled(fixedDelay = 25)` 的 `flushBatches()`：
  - 遍历 `rooms.values()`，对存在待发数据且 `now - room.batchOpenedAt >= batchWindowNanos` 的房间调用 `flushLocked(room, now)`；
  - 每次 `flushLocked(room, now)`：
    1. 若 `pending.isEmpty()` 直接返回；
    2. `pending.size() == 1` → 序列化为 `MessageFrame("message", ...)`；
    3. `pending.size() >= 2` → 序列化为 `BatchMessageFrame("messages", List.copyOf(pending))`（**整批仅序列化一次 `TextMessage`**）；
    4. `pending.clear()`，`room.batchOpenedAt = 0`，`room.lastFlushedAt = now`；
    5. 遍历 `room.members`，对每个 `READY` 成员调用 `offer(member, frame)`（共享同一份 `TextMessage` 对象）。

#### 4. 锁与生命周期边界
- **序列化开销**：20 条弹幕打包为一个 JSON 约 3–5 KB，单次序列化耗时 < 0.05 ms，且与 `room` 成员遍历在同一同步块内保证同房间帧顺序与 `ready` / `resync_required` 严格有序。
- **退订与停机清理**：在 `disconnected(Room)`、`stop()` 及 `maintain()` 清理 `retiring` 房间时，同步清空 `room.pending`，防止旧订阅缓冲的残余消息在重连后乱序或向关闭房间下发。
- **出站背压兼容**：每个 `Connection` 的 `outgoing` 队列仍按 `QUEUE_BYTES (128 KB)`、`queueCapacity (64)` 与 `QUEUE_AGE (2 s)` 实施背压；单帧 20 条仅占 ~4 KB，不会触发单帧超限。

---

### 3.2 前端协议解码与消费对接

1. **[roomMessagesClient.ts](../../../frontend/src/room/roomMessagesClient.ts)**：
   - `RoomFrame` 联合类型新增 `| { type: 'messages'; items: RoomMessage[] }`；
   - 抽取 `decodeRoomMessage(raw: unknown): RoomMessage | null` 校验 5 个必填字段；
   - `decodeRoomFrame` 处理 `parsed.type === 'messages'`：校验 `Array.isArray(parsed.items)` 且 `parsed.items.length > 0`，逐项通过 `decodeRoomMessage` 校验，任一项非法则整帧判定无效返回 `null`。
2. **[useRoomMessages.ts](../../../frontend/src/room/useRoomMessages.ts#L166-L175)**：
   - 在 `state.value === 'ready'` 分支新增：
     ```ts
     } else if (frame.type === 'messages') {
       receiveMessages(frame.items, false)
     }
     ```
   - `receiveMessages` 原本即接收 `RoomMessage[]`，天然支持单次批量合并、按 `roomSeq` 排序、去重及仅触发一次 Vue 响应式更新（反而减少前端高频 DOM 重排）。

---

## 4. 配置项与回滚策略

在 [application.yaml](../../../backend/liveflow-api/src/main/resources/application.yaml) 的 `liveflow.room-messages` 下新增：

```yaml
liveflow:
  room-messages:
    connection-limit: ${LIVEFLOW_ROOM_MESSAGES_CONNECTION_LIMIT:512}
    batch-window-millis: ${LIVEFLOW_ROOM_MESSAGES_BATCH_WINDOW_MILLIS:80}
    batch-max-size: ${LIVEFLOW_ROOM_MESSAGES_BATCH_MAX_SIZE:20}
```

- **一键回滚**：设置 `LIVEFLOW_ROOM_MESSAGES_BATCH_WINDOW_MILLIS=0` 即可立即退化为全量单帧直发 `message`，无需回滚代码。
- **滚动发布兼容性**：需先上线前端（同时兼容 `message` 与 `messages`），再开启后端合包；或先以 `batch-window-millis=0` 滚动发布后端，待前端就绪后再开启 `80 ms` 窗口。

---

## 5. 验证计划

1. **单元测试与前端构建**：
   - 后端补充 `RoomSocketHandler` 微批单元测试：验证冷房首条直发 `message`、窗口内连续多条合并为 `messages`、满 `batchMaxSize` 立即提前 flush、`batch-window-millis=0` 关闭合包、以及 `disconnected`/`stop` 清空 `pending`。
   - 前端执行 `npm run build`（`vue-tsc --noEmit && vite build`）校验类型与构建；运行后端 `./mvnw clean verify`。
2. **1,500 连接高扇出对比压测**：
   - 升级压测客户端 `bench_viewer_worker.mjs` 支持统计 `messages` 批量帧中的每条 `item`（精确计数、逐条 `roomSeq` 去重校验、逐条端到端延迟采样）；
   - 在相同三实例环境复测 **`1,500 连接 × 20 条/秒`（30,000 条/秒）**、**`1,500 连接 × 35 条/秒`（52,500 条/秒）** 与 **`1,500 连接 × 40 条/秒`（60,000 条/秒）**，输出第二阶段对比压测报告。
