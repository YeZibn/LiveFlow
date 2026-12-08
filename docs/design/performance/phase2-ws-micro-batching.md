# LiveFlow 第二阶段性能优化设计：WebSocket 房间级微批合并帧

- **文档状态**：已实现（Kafka 式统一微批与事件驱动精确延时刷出均已在 `RoomSocketHandler` 中实现）
- **基线与拐点证据**：[第一阶段优化对比与 1,500 连接阶梯压测报告](../../benchmarks/three-instance-2026-12-04/comparison-phase1.md) · [第二阶段对比压测报告](../../benchmarks/three-instance-2026-12-04/comparison-phase2.md)
- **关联设计**：[第一阶段热路径性能优化设计](phase1-hot-path-optimization.md) · [第三阶段 WS 丢旧保新分级背压设计](phase3-ws-drop-oldest-backpressure.md) · [直播间弹幕 V2 设计](../room-messages/v2/design.md)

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
  1. 借鉴 Kafka Producer 的 `linger.ms + batch.size` 机制，在 `RoomSocketHandler` 按**房间（Room）维度**引入统一微批合并帧：以时间窗口（默认 **80 ms**）、条数上限（默认 **20 条**）与字节上限（默认 **16 KB**）三阈值统一触发 Flush；
  2. 去除隐式的冷热房间分支判断（无需维护 `lastFlushedAt`），使并发与稀疏场景走同一条可预测的缓冲与刷出路径，且突发 2–3 条弹幕也可直接合包；
  3. 保持**协议向后兼容**：单条 Flush 仍发原 `message` 帧，≥ 2 条 Flush 仅序列化一次并下发 `messages` 批量帧；前端同时兼容两类帧；
  4. 提供配置一键开关（`batch-window-millis=0` 退化为逐条直发）。
- **本阶段非目标**：
  - 不改变 Kafka 生产/消费、Redis Pub/Sub 通道协议与 MySQL 历史存储；
  - 不做弹幕抽样丢弃（仍坚持全量不丢交付）；
  - 不引入复杂的冷热房间状态机（80 ms 处于人眼 100–150 ms 感知阈值内，以极小固定等待换取显著更低的复杂度与写放大）。

### 1.3 验收目标（同环境三实例对比）
在相同本地三实例环境（`18081/18082/18083`，单实例 `-Xmx512m`，6 分区 Kafka，开启 `room-cache`）下：
- **900 并发连接高扇出推送（50–70 条/秒）**：交付率 **100%**、0 重复、0 异常断连、0 落库丢失，扇出交付速率突破 **50,000+ 条/秒**，WS 实际写帧量下降 **80%+**；
- **边界与单测验证**：验证 `batchOpenedAt` 不被后续消息重置、达到 20 条或 16 KB 立即提前 Flush、80 ms 到期定时 Flush、单条发 `message` / 多条发 `messages`，以及 `batch-window-millis=0` 一键回退直发。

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

### 3.1 后端房间级 Kafka 式微批缓冲（`RoomSocketHandler`）

#### 1. `Room` 内部状态
在 [RoomSocketHandler.java](../../../backend/liveflow-api/src/main/java/com/liveflow/api/room/message/RoomSocketHandler.java) 的 `Room` 内部类中维护微批缓冲状态（均由房间锁保护，不保留 `lastFlushedAt`）：
```java
final List<MessageItem> pending = new ArrayList<>();
long batchGeneration;
int pendingBytes;
ScheduledFuture<?> flushTask;
```
其中 `MessageItem` 为不带 `type` 字段的消息载体：`record MessageItem(String roomSeq, UUID messageId, String senderName, String content, String sentAt) {}`，批量帧封装为 `record BatchMessageFrame(String type, List<MessageItem> items) {}`。`batchGeneration` 为单调递增的批次代次（用于回调 $O(1)$ 核对是否已被提前刷出），`flushTask` 保存当前待触发的延时句柄以便提前刷出或退订时立即 `cancel(false)` 回收。

#### 2. 统一 Flush 触发条件
$$\text{Flush} = (\text{pending.size} \ge \text{batchMaxSize}) \lor (\text{pendingBytes} \ge \text{batchMaxBytes}) \lor (\text{自首条入队起经过 } \text{batchWindowNanos})$$

#### 3. `deliver(Room room, Message message)` 逻辑
```text
收到 Redis Pub/Sub 弹幕消息 -> 构造 MessageItem 并估算其序列化字节数 itemBytes：
  获取 synchronized (room):
    1. 若房间已失效、retiring、未 ready 或已 stopped，直接丢弃返回。
    2. 若 batchWindowNanos == 0（关闭合包）：
       直接序列化单帧 message 并向所有 READY 成员 offer，返回。
    3. 统一入队（不区分房间冷热）：
       boolean opened = pending.isEmpty();
       pending.add(item)；
       room.pendingBytes += itemBytes；
       若 pending.size() >= batchMaxSize（默认 20）或 room.pendingBytes >= batchMaxBytes（默认 16 KB）：
         立即调用 flushLocked(room) 提前下发（若之前已有未触发的 flushTask，在 clearPendingLocked 中 cancel(false) 取消），返回；
       若 opened（缓冲由空变非空，且未立即触达条数/字节上限）：
         long generation = ++room.batchGeneration；
         向单线程守护调度器 batchFlusher 提交一次性精确延时任务：
           room.flushTask = batchFlusher.schedule(
               () -> flushBatch(room, generation), batchWindowNanos, TimeUnit.NANOSECONDS)；
         （后续到达的消息不重置定时器，确保单条弹幕最多等待 batchWindowNanos，防止窗口饿死）。
```

#### 4. 事件驱动精确窗口刷出（替代 25ms 全局轮询）
- **改造动机**：原 `@Scheduled(fixedDelay = 25)` 每 25 ms 全量扫描 `rooms.values()`，不仅空房时存在无谓轮询，且 `fixedDelay` 叠加本轮刷批耗时会引入 `0–25+ ms` 量化抖动，导致评测小窗口（如 `20 ms` / `40 ms`）时实际延迟失真。
- **单线程精确调度器 `batchFlusher`**：在 `RoomSocketHandler` 内持有独立单线程守护 `ScheduledExecutorService`（配合 `setRemoveOnCancelPolicy(true)`，取消任务时立即从延时队列移出，防高频提前刷出造成堆内存残留）；调度线程到点后直接调用 `flushBatch(Room room, long expectedGeneration)`：
  - 获取 `synchronized (room)`：若房间已失效、`retiring`、未 `ready`、已 `stopped`、`pending.isEmpty()` 或 `room.batchGeneration != expectedGeneration`（说明已被条数/字节上限提前刷出或已切入下一批次），直接 $O(1)$ 返回；
  - 否则调用 `flushLocked(room)`：
    1. 若 `pending.isEmpty()` 直接返回；
    2. `pending.size() == 1` → 序列化为 `MessageFrame("message", ...)`；
    3. `pending.size() >= 2` → 序列化为 `BatchMessageFrame("messages", List.copyOf(pending))`（**整批仅序列化一次 `TextMessage`**）；
    4. `clearPendingLocked(room)`：`pending.clear()`、`room.pendingBytes = 0`、`room.batchGeneration++`（使旧代次任务失效），若 `room.flushTask != null` 则 `cancel(false)` 并置 `null`；
    5. 遍历 `room.members`，对每个 `READY` 成员调用 `offer(member, frame)`（共享同一份 `TextMessage` 对象）。

#### 5. 锁、字节边界与生命周期
- **字节上限估算**：单条弹幕最坏约 550–600 字节（100 字符 UTF-8 + UUID/昵称/时间戳/JSON 包装），估算值按 `item.content().length() * 3 + item.senderName().length() * 3 + 160`（保守上界，无额外分配）；达到 `batchMaxBytes`（默认 `16384` = 16 KB）即刻 Flush，确保单帧远小于连接出站队列 `QUEUE_BYTES = 128 KB`。
- **退订与停机清理**：在 `disconnected(Room)`、`stop()` 及 `maintain()` 清理 `retiring` 房间时，通过 `clearPendingLocked(room)` 同步清空 `room.pending`、取消未触发的 `flushTask` 并推进 `batchGeneration`；`stop()` 同步关闭 `batchFlusher.shutdownNow()` 释放守护线程，防止停机后残留回调或资源泄漏。
- **取舍说明**：相比冷房首条直发，统一微批会使稀疏房间的单条弹幕等待约 `batchWindowNanos`（默认 `~80 ms`，消除原 25 ms 轮询带来的 `80–105 ms` 抖动），同时零空转、无需全表扫描 `rooms.values()`，便于在服务器上精准评测 `20 / 40 / 80 / 150 ms` 等多档窗口参数。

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
    batch-max-bytes: ${LIVEFLOW_ROOM_MESSAGES_BATCH_MAX_BYTES:16384}
```

- **一键回滚**：设置 `LIVEFLOW_ROOM_MESSAGES_BATCH_WINDOW_MILLIS=0` 即可立即退化为全量单帧直发 `message`，无需回滚代码。
- **滚动发布兼容性**：需先上线前端（同时兼容 `message` 与 `messages`），再开启后端合包；或先以 `batch-window-millis=0` 滚动发布后端，待前端就绪后再开启 `80 ms` 窗口。

---

## 5. 验证计划

1. **单元测试与前端构建**：
   - 后端更新 `RoomSocketMicroBatchTest`：验证精确延时窗口到期单条发 `message` / 多条发 `messages`、达到 `batchMaxSize`（20 条）或 `batchMaxBytes`（16 KB）提前 Flush 并取消旧延时任务（不重复刷出）、后续消息不重置窗口期限、`batch-window-millis=0` 关闭合包，以及 `disconnected`/`stop` 清空 `pending` 与关闭调度器。
   - 前端执行 `npm run build`（`vue-tsc --noEmit && vite build`）校验类型与构建；运行后端 `./mvnw clean verify`。
2. **1,500 连接高扇出对比压测**：
   - 升级压测客户端 `bench_viewer_worker.mjs` 支持统计 `messages` 批量帧中的每条 `item`（精确计数、逐条 `roomSeq` 去重校验、逐条端到端延迟采样）；
   - 在相同三实例环境复测 **`1,500 连接 × 20 条/秒`（30,000 条/秒）**、**`1,500 连接 × 35 条/秒`（52,500 条/秒）** 与 **`1,500 连接 × 40 条/秒`（60,000 条/秒）**，输出第二阶段对比压测报告。
