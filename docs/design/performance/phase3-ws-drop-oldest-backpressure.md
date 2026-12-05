# LiveFlow 第三阶段性能优化设计：WebSocket 丢旧保新分级背压与前后端窗口对齐

- **文档状态**：已实现并验证
- **基线与压测证据**：[16 核三实例集群压测与微批 A/B 报告](../../benchmarks/ubuntu-wsl-three-instance-2026-12-05/report.md)
- **关联设计**：[第二阶段 WS 房间级微批合并帧](phase2-ws-micro-batching.md) · [第四阶段实时恢复简化与心跳修正](phase4-ws-recovery-simplification-and-heartbeat-fix.md) · [直播间弹幕 V2 存储与连接资源](../room-messages/v2/storage.md#jvm-连接资源) · [直播间弹幕模块设计](../room-messages/design.md)

---

## 1. 背景、目标与范围

### 1.1 当前行为与问题（已实现现状）
截至第二阶段完成，[RoomSocketHandler.java](../../../backend/liveflow-api/src/main/java/com/liveflow/api/room/message/RoomSocketHandler.java) 对每条 WebSocket 连接采用 **Fail-Fast（一刀切踢断）** 背压策略：
- **后端现状**：单连接使用 `synchronized(connection)` + `ArrayBlockingQueue` 维护 `64 帧`、`128 KiB` 字节上限与出队 `2 秒` 滞留检查（`QUEUE_AGE`），叠加 Tomcat 容器 `5 秒` 阻塞写超时；前 3 项任一超限即直接以 `1013 SERVICE_OVERLOAD` 关闭连接。
- **前端现状**：[useRoomMessages.ts](../../../frontend/src/room/useRoomMessages.ts#L8) 的实时跟随窗口为 `HISTORY_LIMIT = 100` 条，通过 `mergeMessages(..., HISTORY_LIMIT)` 裁剪最新 100 条；用户上翻历史时通过 `loadOlder(beforeSeq = displayed[0].roomSeq)` 直查 MySQL。

该策略在真实公网弱网场景存在两类缺陷：
1. **易触发重连风暴**：移动端切网或瞬时抖动 2–3 秒非常普遍，滞留 2 秒即直接踢断 `1013`，在热点房间抖动时会引发大量客户端集中领票（`ws-ticket`）、重新握手与增量补拉，放大上游鉴权与 Redis/MySQL 压力。
2. **前后端水位割裂与字节限流冗余**：后端按 `128 KiB` 和帧数截断，与前端“只保留最新 N 条实时弹幕、更早记录查 MySQL”的业务模型脱节；同时在冷清房间抖动 2.1 秒仅积压 3–5 条时直接踢断或误删，既无性能收益又破坏聊天上下文。

### 1.2 已确认设计目标与范围
- **已确认核心决策**：
  1. **前后端窗口对齐**：前端实时跟随窗口调整为 **`W = 50` 条**，后端出站淘汰保底条数同步锚定为 **`50` 条**。
  2. **移除 `128 KiB` 字节上限**：改以**真实弹幕条数**与总帧槽作为单连接背压锚点，移除 `QUEUE_BYTES` 与 `connection.bytes` 计数。
  3. **双水位滞回 + 丢旧保新（方案 2）**：
     - **帧分级**：控制帧永不丢弃，仅实时弹幕帧（`message` / `messages`）允许淘汰；
     - **入队高水位（`100` 条）**：允许短时突发缓冲至 `100` 条零丢帧，超限时从队头跳过控制帧淘汰最老弹幕帧，且严格保证淘汰后队列仍留存 **`≥ 50` 条**；
     - **出队滞留软跳过（`2 秒`）**：队头弹幕滞留超过 `2 秒` **且**淘汰该帧后队列仍剩 **`≥ 50` 条**时跳过丢弃，否则照常发送；
     - **僵死硬兜底**：Tomcat `5 秒` 阻塞写超时、`IOException`、心跳超时（`20s + 10s`）或控制帧独自占满队列帧槽时强制关闭连接并释放资源。
  4. **并发结构升级**：将每连接出站队列由 `synchronized(connection)` + `ArrayBlockingQueue` 升级为 **`ReentrantLock` + `Condition` + `ArrayDeque`**，支持跳过队头控制帧的精准淘汰，并消除 Java 21 虚拟线程 `pinning` 风险。
- **非目标**：
  - 不变更 WebSocket 下行帧 JSON 结构（不新增控制帧或字段，前端 `decodeRoomFrame` 零改动）；
  - 不变更房间级微批合并策略（仍沿用 `80 ms / 20 条 / 16 KiB`）；
  - 不变更 Kafka 持久化消费组与 MySQL 历史存储（历史数据始终 100% 完整，慢连接丢弃实时帧不影响历史记录）。

---

## 2. 内存上界论证与“零空洞”核心不变量

### 2.1 为什么移除 `128 KiB` 后内存反而更紧、更安全？
1. **入口正文硬上限**：[RoomMessageService.normalize](../../../backend/liveflow-core/src/main/java/com/liveflow/core/room/message/RoomMessageService.java#L277) 强制单条弹幕正文 `1 ≤ codePointCount ≤ 100`。即便极端填充 100 个 4 字节 Emoji + 超长昵称 + `roomSeq` / `messageId` / `sentAt` 与 JSON 包装，单条序列化载荷最坏 **`≤ 650 B`**（常规中英文仅 **`~220–300 B`**）。
2. **房间内零拷贝共享**：[RoomSocketHandler.dispatchFrameLocked](../../../backend/liveflow-api/src/main/java/com/liveflow/api/room/message/RoomSocketHandler.java#L353-L359) 对每批弹幕仅序列化一次 `TextMessage`，房间内所有连接共享同一个不可变对象引用。
3. **最坏堆内存估算**：
   - 入队高水位 `100` 条 + 最多 1 个未触发淘汰的批尾余量（`batchMaxSize - 1 = 19` 条）= 队列最坏存 `119` 条弹幕；
   - 极端全 Emoji 独立房间下，单连接最坏体量 `119 × 650 B ≈ 75 KiB`（常规体量仅 **`~25–30 KiB`**），天然显著低于原 `128 KiB` 上限；
   - 同房间 `4,096` 连接共享同一批 `TextMessage` 引用，每连接实际额外堆开销仅为队列槽位与 `Output` 对象（`< 6 KiB`）。
4. **消除截断空洞**：不再存在“长弹幕提前撞击 `128 KiB` 导致连 50 条都装不下，从而在前端制造中间空洞”的异常分支。

### 2.2 前端“零中间空洞”核心不变量（数学证明）
设前端实时跟随窗口为 `W = 50`，后端可淘汰判定条件始终满足：

$$\text{canDrop}(\text{head}) \iff \text{head.droppable} \land (\text{droppableMessages} - \text{head.messageCount} \ge W)$$

**证明**：
- **情况 1（未发生任何淘汰）**：队列中全部实时弹幕按序送达前端，与旧窗口连续衔接，无空洞。
- **情况 2（发生过至少一次入队淘汰或出队跳过）**：由 $\text{canDrop}$ 约束可知，淘汰结束后队列内剩余的连续最新弹幕总条数必然 **$\ge 50$**（记为连续区间 $[k, N]$，其中 $N - k + 1 \ge 50$）。当该批连续弹幕送达前端后，[useRoomMessages.ts](../../../frontend/src/room/useRoomMessages.ts#L301) 执行 `merged.slice(-50)`，此前旧窗口内残留的更早消息会被 **100% 完整挤出**，前端实时列表变为连续区间 $[N - 49, N]$，**绝无中间空洞**。
- **回看衔接**：用户上滑触发 `loadOlder()` 时，[beginReading](../../../frontend/src/room/useRoomMessages.ts#L227-L237) 取 `beforeSeq = displayed[0].roomSeq = N - 49` 查询 MySQL 历史接口，精准接回更早的 $[N - 149, N - 50]$，全链路前后无缝衔接。

---

## 3. 端到端可见行为与边界推演

| 编号 | 场景与触发条件 | 后端队列状态与动作 | 前端可见结果 |
| --- | --- | --- | --- |
| **C1** | **正常网络与短时抖动（≤ 1s）**：热点房 100 条/秒，瞬时攒到 60–90 条，滞留 < 2s | `droppableMessages ≤ 100` 且 `age ≤ 2s` → **0 丢弃**，全部按序写出 | 100% 完整交付，压测稳态档（`7,500 × 100/s`）零丢帧 |
| **C2** | **冷清/普通房弱网**：3 条/秒，网络卡顿 3s，队列积压 9 条（`age = 3s`） | 虽 `age > 2s`，但 `9 - head.count < 50` → **不满足保底前提，0 丢弃**，恢复后毫秒级全部发出 | 聊天室上下文完整保留，零误伤 |
| **C3** | **热点房持续弱网**：100 条/秒，网络卡顿 3s（涌入 300 条） | 入队超 `100` 条时滚动淘汰旧帧；网络在第 3s 恢复出队时若队头 `age > 2s`，继续跳过旧帧直至剩余最新连续 `50–69` 条（~10–15 KiB）一次性写出；**连接不断开** | 前端 `slice(-50)` 自动刷新为连续最新 50 条，零空洞、零重连风暴；上滑直连 MySQL 无缝查更早记录 |
| **C4** | **上翻回看中发生拥堵**：用户处于 `reading` 模式浏览 `[101..150]`，此时后台发生热点丢旧 | 后端向连接推送最新连续 `≥ 50` 条 `[451..500]`；前端 `reading` 视图冻结在 `[101..150]` 不受干扰，`recent` 静默更新为 `[451..500]` | 回看过程零跳动；点击“回到最新”立即切换至连续最新 50 条 |
| **C5** | **控制帧混排**：队头存在 `ready`、`PingMessage`、`resync_required` 或 `history_progress`，其后积压超 `100` 条弹幕 | 入队淘汰与出队跳过均严格忽略 `droppable == false` 的控制帧，仅淘汰其后的旧弹幕帧 | 建连确认、心跳保活与水位同步 100% 不受丢旧影响 |
| **C6** | **对端断网 / TCP 僵死 / 控制帧塞满** | `writeLoop` 在 `sendMessage` 阻塞 5s 触发 Tomcat 写超时抛异常；或 30s 无 Pong 心跳超时；或队列内无任何可淘汰弹幕帧且控制帧撑爆 `queueCapacity` → 强制关闭连接，释放 `capacity` 许可 | 服务端 FD、虚拟线程与队列内存可靠回收，不影响同房间其他观众 |

---

## 4. 详细设计

### 4.1 后端出站队列重构（`RoomSocketHandler`）

#### 1. 帧分级与数据结构
将 [RoomSocketHandler.java](../../../backend/liveflow-api/src/main/java/com/liveflow/api/room/message/RoomSocketHandler.java#L685-L704) 的 `Output` 与 `Connection` 调整为：

```java
private record Output(
        WebSocketMessage<?> frame,
        CloseStatus closeStatus,
        long queuedAt,
        int messageCount,
        boolean droppable) {}

private static final class Connection {
    final WebSocketSession socket;
    final ReentrantLock lock = new ReentrantLock();
    final Condition notEmpty = lock.newCondition();
    final ArrayDeque<Output> outgoing;
    final long openedAt = System.nanoTime();
    volatile State state = State.PENDING;
    Binding binding;
    long lastCheck;
    long lastPing;
    long lastHistoryProgress;
    boolean awaitingPong;
    boolean checking;
    int droppableMessages;

    Connection(WebSocketSession socket, int capacity) {
        this.socket = socket;
        this.outgoing = new ArrayDeque<>(Math.min(capacity, 64));
    }
}
```

#### 2. 全量 `offer` 调用点分级映射
核对 `RoomSocketHandler` 内全部 6 处入队点，确保无遗漏：

| 调用点 | 帧类型 | `droppable` | `messageCount` | 说明 |
| --- | --- | --- | --- | --- |
| `dispatchFrameLocked`（微批关闭直发） | `message` | **`true`** | `1` | 唯一可淘汰弹幕帧入口 |
| `dispatchFrameLocked`（`flushLocked` 微批） | `message` / `messages` | **`true`** | `pending.size()`（1–20） | 唯一可淘汰弹幕帧入口 |
| `ready()` | `ready` | `false` | `0` | 建连就绪控制帧 |
| `resync()` | `resync_required` | `false` | `0` | 订阅重连补拉控制帧 |
| `syncHistoryProgress()` | `history_progress` | `false` | `0` | 历史水位推进控制帧 |
| `maintain()` 心跳 | `PingMessage` | `false` | `0` | 协议心跳探针 |
| `close()` | `error` + `CloseStatus` | `false` | `0` | 终态关闭指令（清空队列后排入） |

#### 3. 锁顺序与并发约束
- **锁顺序不变量**：全局严格保持 **`synchronized (room)` → `connection.lock.lock()`** 单向加锁，任何路径严禁持 `connection.lock` 时获取 `room` 锁，避免死锁。
- **I/O 与外部调用在锁外**：Redis、MySQL 与 `socket.sendMessage()` / `socket.close()` 全部在释放 `connection.lock` 后执行。
- **消除 Pinning**：`writeLoop` 阻塞等待改为 `connection.notEmpty.await()`，替代原 `synchronized` 内状态同步，确保 Java 21 虚拟线程可正常卸载让出载体线程。

#### 4. 入队逻辑 `offer(Connection, WebSocketMessage<?>, int messageCount, boolean droppable)`
```text
调用方已持有 connection.lock：
  1. 若 connection.state == State.CLOSED，返回 false。
  2. 将新帧加入 outgoing 队尾：
     outgoing.addLast(new Output(frame, null, System.nanoTime(), messageCount, droppable))
     若 droppable，connection.droppableMessages += messageCount。
  3. 空间与高水位裁剪循环：
     while (connection.droppableMessages > maxQueuedMessages || outgoing.size() > queueCapacity):
       定位队头起第一个 droppable == true 的元素 candidate（跳过队头控制帧）；
       若 candidate == null：
         // 全是不可丢弃的控制帧却撑爆 queueCapacity，走硬熔断
         slowConnections.increment()
         closeLocked(connection, CloseStatus.SERVICE_OVERLOAD, null)
         return false
       若 connection.droppableMessages - candidate.messageCount >= retainMessages：
         从 outgoing 移除 candidate
         connection.droppableMessages -= candidate.messageCount
         droppedOverflowFrames.increment()
         droppedOverflowMessages.increment(candidate.messageCount)
       否则：
         // 满足以下两种合法状态之一：
         // (a) outgoing.size() <= queueCapacity 且总条数在 [retainMessages, retainMessages + batchMaxSize - 1]
         //     （因单批最多 20 条而略高于高水位，属批尾余量，保留以维持无空洞不变量）→ break
         // (b) outgoing.size() > queueCapacity（控制帧+受保底的弹幕帧撑爆物理槽位）→ 硬熔断 closeLocked(..., SERVICE_OVERLOAD)
         若 outgoing.size() > queueCapacity：
           slowConnections.increment()
           closeLocked(connection, CloseStatus.SERVICE_OVERLOAD, null)
           return false
         break
  4. connection.notEmpty.signal()
  5. return true
```

> **边界细节说明**：当 `maxQueuedMessages = 100`、`retainMessages = 50`、`batchMaxSize = 20` 时，`100 - 20 = 80 ≥ 50`，正常超限时总能安全淘汰至少一整批；只有极端配置把 `maxQueuedMessages` 设得接近 `retainMessages` 时才会触及批尾余量分支，上述规则对此同样安全自洽。

#### 5. 出队逻辑 `writeLoop(Connection)`
```text
while (true):
  Output output = null
  connection.lock.lock()
  try:
    while (outgoing.isEmpty()):
      connection.notEmpty.await()
    long now = System.nanoTime()
    while (!outgoing.isEmpty()):
      Output head = outgoing.pollFirst()
      if (head.droppable()):
        connection.droppableMessages -= head.messageCount()
      if (connection.state == State.CLOSED && head.closeStatus() == null):
        continue
      // 仅在“滞留超 2s 且弹出该帧后剩余弹幕仍 >= 50 条”时跳过丢弃
      if (head.droppable()
          && now - head.queuedAt() > queueStaleNanos
          && connection.droppableMessages >= retainMessages):
        droppedStaleFrames.increment()
        droppedStaleMessages.increment(head.messageCount())
        continue
      output = head
      break
  finally:
    connection.lock.unlock()

  if (output == null) continue
  if (output.frame() != null && connection.socket.isOpen()):
    connection.socket.sendMessage(output.frame())
    int payloadBytes = output.frame().getPayloadLength()
    if (payloadBytes > 0) sentBytes.increment(payloadBytes)
  if (output.closeStatus() != null):
    status = output.closeStatus()
    break
```

> **注意关闭顺序**：`closeLocked(connection, status, frame)` 清空 `outgoing` 时需同步归零 `connection.droppableMessages = 0`，压入终态 `Output(frame, status, now, 0, false)` 并调用 `connection.notEmpty.signal()`，确保 `writeLoop` 必然醒来执行优雅关闭。

---

### 4.2 前端实时窗口对齐（`useRoomMessages.ts`）

在 [useRoomMessages.ts](../../../frontend/src/room/useRoomMessages.ts#L8) 中：
- 将 `const HISTORY_LIMIT = 100` 调整为 `const RECENT_WINDOW_LIMIT = 50`（仅用于 `receiveMessages` 中 `recent.value = mergeMessages(recent.value, incoming, persisted, RECENT_WINDOW_LIMIT)`）；
- 首次进房调用 `requestRoomHistory(sessionId, roomId)` 与上翻调用 `loadOlder(beforeSeq)` 的后端分页接口保持默认 100 条/页不变：
  - 首次进房拿到最近 100 条后，`receiveMessages` 自动截取最新 50 条展示；
  - 上翻历史时 `beginReading()` 以 `displayed[0].roomSeq` 作为 `beforeSeq` 查 MySQL，回看视图不截断，用户可连续向前翻页。

---

### 4.3 配置项与可观测性指标

#### 1. 配置项（[application.yaml](../../../backend/liveflow-api/src/main/resources/application.yaml)）
| 配置路径 | 环境变量 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `liveflow.room-messages.queue-capacity` | `LIVEFLOW_ROOM_MESSAGES_QUEUE_CAPACITY` | `128` | 单连接出站队列最大物理帧槽（原默认 `64`；上调至 `128` 以兼容未开微批时 `100` 条高水位 + 控制帧余量） |
| `liveflow.room-messages.queue-retain-messages` | `LIVEFLOW_ROOM_MESSAGES_QUEUE_RETAIN_MESSAGES` | `50` | 丢旧保底弹幕条数（对齐前端 `RECENT_WINDOW_LIMIT = 50`） |
| `liveflow.room-messages.queue-max-messages` | `LIVEFLOW_ROOM_MESSAGES_QUEUE_MAX_MESSAGES` | `100` | 入队弹幕条数高水位（允许热点房 ~1s 抖动缓冲零丢帧） |
| `liveflow.room-messages.queue-stale-seconds` | `LIVEFLOW_ROOM_MESSAGES_QUEUE_STALE_SECONDS` | `2` | 出队滞留软跳过阈值（秒） |
| `liveflow.room-messages.write-timeout-millis` | `LIVEFLOW_ROOM_MESSAGES_WRITE_TIMEOUT_MILLIS` | `5000` | Tomcat 单次阻塞写超时（僵死硬断开兜底） |

校验约束（启动期 Fail-Fast）：`queueCapacity >= 1`、`queueRetainMessages >= 1`、`queueMaxMessages >= queueRetainMessages`、`queueStaleSeconds >= 1`。

#### 2. Micrometer 指标
| 指标名 | 类型 | 标签 | 语义 |
| --- | --- | --- | --- |
| `liveflow.room.ws.dropped.frames` | Counter | `reason=overflow\|stale` | 被软丢弃的弹幕帧数 |
| `liveflow.room.ws.dropped.messages` | Counter | `reason=overflow\|stale` | 被软丢弃的真实弹幕条数（批帧按 `items.size()` 累加） |
| `liveflow.room.ws.slow.connections` | Counter | 无 | 真正触发硬熔断关闭的慢连接数（保留既有指标名兼容） |
| `liveflow.room.ws.sent.bytes` | Counter | 无 | 实际写出字节数（保留既有指标名兼容） |

---

## 5. 兼容、回滚与风险评估

1. **协议兼容性**：零新增帧类型、零字段改动，旧前端可直接连接新后端；前端调整 `RECENT_WINDOW_LIMIT = 50` 后与后端保底水位完全一致。
2. **既有测试影响**：`RoomSocketHandlerTest` 中原有“验证队列满或滞留 2s 触发 `1013` 断开”的测试需更新为验证“丢旧保新不断连 + 仅控制帧溢出/写超时才断开”，同时保留 `RoomSocketHandler` 的测试便捷构造器。
3. **调优与回滚**：所有水位参数均支持环境变量覆盖；若线上需观察或调整，可直接调大 `LIVEFLOW_ROOM_MESSAGES_QUEUE_MAX_MESSAGES` 或 `QUEUE_STALE_SECONDS` 放宽丢弃灵敏度，无需重新发版。

---

## 6. 最小验收测试矩阵

实现完成后必须通过以下自动化验证：
1. **后端单元测试（`RoomSocketHandlerTest`）**：
   - **T1（少量积压不误丢）**：积压 `< 50` 条（例如 10 条）且队头滞留 `> 2s` → 全部送达、0 丢弃、不断连；
   - **T2（入队高水位丢旧保新）**：写线程阻塞期间连续入队 `150` 条弹幕 → 连接不断开，恢复后收到连续最新弹幕（总条数 `≥ 50` 且包含最后一条），`dropped.messages{reason=overflow} > 0`；
   - **T3（出队 2s 滞留跳过且保底 ≥ 50 条）**：队列含 `80` 条且前 30 条滞留 `> 2s` → 跳过最老 30 条，发出最新连续 `50` 条，连接不断开，`dropped.messages{reason=stale} == 30`；
   - **T4（控制帧永不误丢）**：队头排入 `ready` / `PingMessage` / `resync_required`，其后涌入超 `100` 条弹幕 → 所有控制帧 100% 送达，仅丢弃其后的旧弹幕；
   - **T5（僵死硬断开）**：`socket.sendMessage` 抛 `IOException`（模拟 5s 写超时或断网）→ 连接关闭、移出房间并释放 `capacity`；
   - **T6（控制帧撑爆槽位兜底）**：仅入队不可丢弃控制帧超过 `queueCapacity` → 触发 `1013 SERVICE_OVERLOAD` 关闭。
2. **前端测试与构建（`frontend`）**：
   - 验证实时窗口裁剪至 `50` 条；收到 `50` 条连续新弹幕时完整覆盖旧窗口无空洞，且 `loadOlder` 以新窗口最小 `roomSeq` 正确查询历史；
   - `npm run build` 与 `npm test`（若有）全部通过。
3. **后端全量构建**：`./mvnw clean verify` 全量单元测试与集成测试 0 失败。

---

## 7. 决策状态与关联文档同步

- **文档状态**：**已确认**（方案 2 双水位滞回 + `W = 50` + 移除 `128 KiB`），待进入代码实现与测试验证。
- **已同步引用**：
  - [直播间弹幕 V2 存储与连接资源](../room-messages/v2/storage.md#jvm-连接资源)（注明当前已实现为 Fail-Fast，目标演进方案见本设计稿）
  - [第二阶段 WS 房间级微批合并帧](phase2-ws-micro-batching.md)（补充关联链接至第三阶段设计）
