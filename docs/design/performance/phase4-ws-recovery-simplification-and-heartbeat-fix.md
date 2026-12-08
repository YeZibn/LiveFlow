# LiveFlow 第四阶段设计：实时恢复链路简化与 WebSocket 心跳计时修正

- **文档状态**：已实现并验证（恢复简化、心跳防竞态与 `enum HeartbeatState` 显式状态机重构均已在 `RoomSocketHandler` 中实现并通过单测回归）
- **关联设计**：[第三阶段 WS 丢旧保新分级背压](phase3-ws-drop-oldest-backpressure.md) · [第五阶段 WS 网关职责拆分与事件驱动生命周期重构](phase5-ws-gateway-modular-refactoring.md) · [直播间弹幕 V2 API 与前端恢复](../room-messages/v2/api.md#前端合并与恢复) · [直播间弹幕 V2 存储与连接资源](../room-messages/v2/storage.md#房间频道与订阅) · [直播间弹幕 V2 设计总纲](../room-messages/v2/design.md)

---

## 1. 背景、目标与架构取舍

### 1.1 当前实现与问题（已实现现状）
截至第三阶段完成，LiveFlow 的前端实时窗口已对齐为 `50` 条，服务端单连接已实现 `100 / 50 / 2s / 128` 双水位「丢旧保新」分级背压。但当前恢复与心跳链路仍遗留两类历史包袱与缺陷：

1. **恢复链路过度复杂且与 50 条窗口错配**：
   - 后端 [RoomSocketHandler.notifyHistoryProgress](../../../backend/liveflow-api/src/main/java/com/liveflow/api/room/message/RoomSocketHandler.java#L507-L540) 每 3 秒批量查询全部活跃房间的 MySQL 最大落库序号并向连接广播 `history_progress`；
   - 前端 [useRoomMessages.ts](../../../frontend/src/room/useRoomMessages.ts#L345-L378) 在重连、`resync_required` 或 `history_progress` 触发时，使用 `afterSeq = max(0, latestSeen - 20)` 最多连续翻页 5 页（至多 500 条），最终却被 `recent` 的 `slice(-50)` 裁掉前 450 条，既浪费数据库与网络带宽，又引入 `0–1500ms` 随机抖动与复杂状态机；
   - 同时，仅靠 `latestStoredSeq` 无法发现“迟到落库（如 `101` 晚于 `102` 落库）”，反而让 `history_progress` 处于“定期消耗资源却未完全闭环”的尴尬位置。
2. **心跳 `Ping` 排队期间提前计时，存在误杀活连接 Bug**：
   - [RoomSocketHandler.maintainReadyLocked](../../../backend/liveflow-api/src/main/java/com/liveflow/api/room/message/RoomSocketHandler.java#L577-L584) 在把 `PingMessage` 压入 `outgoing` 队尾时，**立即**置 `awaitingPong = true` 并以入队时刻作为 10 秒超时起点；
   - 若弱网连接队列前排有数帧慢写（每次均低于 5 秒写超时，连接完全健康），累计写出耗时超过 10 秒时，`Ping` 尚未真正从网卡发出即会被误判为 10 秒未回 `Pong` 而关闭连接（`1008 SESSION_NOT_RELIABLE`）。

### 1.2 核心架构原则与已确认取舍
将 LiveFlow 的弹幕读/收模型收敛为一句话原则：

> **WebSocket 推实时，MySQL 查历史，连接就绪时用一页历史建立窗口。**

**明确的业务取舍（已确认）**：
- **接受的权衡**：在线期间若因背压丢旧或毫秒级乱序迟到而偶尔漏收某一条弹幕，客户端不自动发起后台追查——观众可继续流畅看直播；若主动上翻历史或断线重连（且该条仍在最近 50 条与保留期内），则可从 MySQL 查回。广播组移除原 `10 秒` 新鲜度硬过滤（见 3.3 节），确保冷清房轻微 Rebalance 延迟时唯一弹幕不被误杀。
- **不妥协的底线**：写入可靠性与 MySQL 历史完整性仍由发送入口、Kafka 确认与独立持久化消费组严格保证；慢连接丢弃下行帧只记指标、不删历史，也不改变已确认消息的落库承诺。

### 1.3 目标与非目标
- **本阶段目标**：
  1. **统一单页建窗恢复**：首次进房、WebSocket 重连、Redis 订阅恢复（`resync_required`）三种场景完全复用同一套逻辑——在实时通道就绪后拉取 **1 页最近 50 条 MySQL 历史（`limit=50`）**，期间实时帧继续接收，返回后合并比快照更新的实时弹幕并裁至最新 50 条。
  2. **彻底移除 `history_progress` 与多页自动追赶**：删除后端每 3 秒 `notifyHistoryProgress()` 轮询、`HistoryFrame` 与 `lastHistoryProgress`；删除前端 `history_progress` 解码、`latestSeen - 20` 与 5 页 `afterSeq` 自动追赶。
  3. **保持背压无副作用**：维持既有 `100 / 50 / 2s / 128` 丢旧保新策略，丢帧仅记录 Micrometer 指标，不触发任何历史请求。
  4. **独立修正心跳 `Ping` 计时与竞态**：由写线程 `writeLoop` 优先发出到期 `Ping`（不再占用 `outgoing` 帧槽），仅在 `sendMessage(ping)` **实际写出完成后**才开始计算 10 秒 `Pong` 超时，并妥善处理 `Pong` 在 `sendMessage` 返回前即回调到达的竞态。
- **非目标**：
  - 不引入 `historyVersion` 数据库字段、房间级 50 条窗口摘要（Digest）或网关单飞快照缓存；
  - 不破坏后端既有 HTTP `GET /api/v1/rooms/{roomId}/messages` 契约（继续保留 `limit`、`beforeSeq` 与向后兼容的 `afterSeq`/`throughSeq` 参数）；
  - 不改变用户上翻回看（`loadOlder` + `beforeSeq`）的既有体验。

---

## 2. 端到端可见行为矩阵

| 场景 | 触发条件 | 后端行为 | 前端行为与可见结果 |
| --- | --- | --- | --- |
| **首次进房 / 重连 / 订阅恢复** | 收到 `ready` 或 `resync_required` | 仅下发 `ready` 或 `resync_required` 控制帧；不再周期性推送 `history_progress` | 复用同一路径调用 `GET /api/v1/rooms/{roomId}/messages?limit=50`。请求在途期间继续接收实时帧；历史返回后以持久快照为基准合并比快照更新的实时弹幕（`persisted` 权威覆盖冲突项），再保留最新 `50` 条。断线积压 500 条也只查这 1 页。 |
| **在线背压丢旧帧** | 慢连接触发 `100` 条高水位淘汰或 `2s` 滞留跳过 | 维持 `100 / 50 / 2s / 128` 丢旧保新策略，仅累加 `dropped.frames` / `dropped.messages` 指标，不发 `resync_required` | 继续展示较新实时弹幕，不触发额外历史 HTTP 请求，不诱发重连风暴。 |
| **在线偶发漏单条（如 `101` 漏收）** | 收到 `100` 与 `102`，`101` 因乱序或上游跳过未实时到达 | 不做房间级摘要对比，正常落库 `101` 至 MySQL | 在线直接显示 `100、102`；若用户主动上翻回看或重连（且 `101` 已落库并在范围/保留期内），即可从 MySQL 读到 `101`。 |
| **用户上翻回看** | 离开底部触发 `beginReading` / `loadOlder` | `GET /messages?beforeSeq=...` 按既有排他游标返回一页 MySQL 历史 | 从当前阅读列表最小序号向上查 1 页，用返回的 `nextBeforeSeq` 继续上翻；失败保留同游标重试；实时窗口在后台继续独立更新。 |
| **慢写期间心跳保活** | 队列前排有连续慢写（如 3 帧 × 4s = 12s，每次 `< 5s` 写超时） | `maintain` 仅置 `heartbeat = DUE` 不开启 10s 计时；当前帧写完后 `writeLoop` **优先插队发 `Ping`**，写出完成后才切入 `AWAITING_PONG` 开始 10s 等 `Pong` | 活连接绝不因排队超过 10s 被误杀；仅在 `Ping` 实际写出后 10s 无 `Pong` 时关闭 `SESSION_NOT_RELIABLE`。 |

---

## 3. 详细设计

### 3.1 后端清理与 `RoomSocketHandler` 精简

#### 1. 移除 `history_progress` 周期轮询与状态
在 [RoomSocketHandler.java](../../../backend/liveflow-api/src/main/java/com/liveflow/api/room/message/RoomSocketHandler.java) 中：
- 移除 `@Scheduled(fixedDelay = 3000) public void notifyHistoryProgress()`；
- 移除内部 `HistoryFrame` record 与 `Connection.lastHistoryProgress` 字段；
- 移除不再使用的 `RoomHistoryService history` 字段与构造器注入（同步更新构造器重载及 [RoomSocketHandlerTest.java](../../../backend/liveflow-api/src/test/java/com/liveflow/api/room/message/RoomSocketHandlerTest.java)、[RoomSocketMicroBatchTest.java](../../../backend/liveflow-api/src/test/java/com/liveflow/api/room/message/RoomSocketMicroBatchTest.java) 与 [AuthIntegrationTest.java](../../../backend/liveflow-api/src/test/java/com/liveflow/api/auth/AuthIntegrationTest.java)）；
- 删除批量历史进度读取。集成测试通过历史接口验证最大落库序号、迟到记录和分区阻断行为。

#### 2. 心跳 `Ping` 写线程优先发送与 `HeartbeatState` 显式状态机

> **重构演进（已实现并验证）**：原实现使用 `pingDue`、`pingInFlight`、`pongReceivedInFlight`、`awaitingPong` 四个 `boolean` 字段表达心跳阶段，理论存在 $2^4 = 16$ 种组合，阅读与维护心智负担偏高。现已将其收拢为单一互斥枚举 `HeartbeatState`（5 个合法状态），**外部行为、并发语义与 OpenSpec 契约 100% 等价不变**，全部状态受 `connection.lock` 保护：

```java
// Connection 心跳状态字段
private enum HeartbeatState {
    IDLE,          // 正常活跃/空闲，按 lastActivityAt 计算 20s 心跳间隔
    DUE,           // maintain 标记：需由 writeLoop 优先插队发出一次 Ping
    SENDING,       // writeLoop 正在锁外执行 sendMessage(PingMessage)
    SENDING_ACKED, // sendMessage(Ping) 尚未返回前已提前收到对端 Pong
    AWAITING_PONG  // Ping 已写出完成，按 pingSentAt 计算 10s Pong 超时
}

long lastActivityAt;                        // 上次进入 READY 或上次 Ping/Pong 完成时刻（20s 间隔起点）
long pingSentAt;                            // Ping 实际写出完成时刻（10s 超时起点）
HeartbeatState heartbeat = HeartbeatState.IDLE;
```

**状态流转总表（受 `connection.lock` 保护）**：

| 当前状态 | 触发事件 / 线程 | 迁移目标状态 | 副作用 |
| --- | --- | --- | --- |
| 任意状态 | `readyLocked()` / `closeLocked()` | `IDLE` | `readyLocked` 刷新 `lastActivityAt = now` |
| `IDLE` | `maintainReadyLocked`：`now - lastActivityAt >= 20s` | `DUE` | `notEmpty.signal()` 唤醒写线程（不占 `outgoing` 槽位、不提前计时） |
| `DUE` | `writeLoop` 持锁出队（且 `state != CLOSED`） | `SENDING` | 置局部变量 `sendPing = true`，随后释放锁执行 `sendMessage(Ping)` |
| `SENDING` | `handlePongMessage`（`Pong` 早于 `sendMessage` 返回到达） | `SENDING_ACKED` | 刷新 `lastActivityAt = now` |
| `SENDING_ACKED` | `writeLoop` 在 `sendMessage(Ping)` 返回后重新拿锁 | `IDLE` | 刷新 `lastActivityAt = sentAt`，本轮心跳直接闭环，绝不误入超时 |
| `SENDING` | `writeLoop` 在 `sendMessage(Ping)` 返回后重新拿锁 | `AWAITING_PONG` | 记录 `pingSentAt = sentAt`，正式开启 10s 超时窗口 |
| `AWAITING_PONG` | `handlePongMessage`（正常收到 `Pong`） | `IDLE` | 刷新 `lastActivityAt = now` |
| `AWAITING_PONG` | `maintainReadyLocked`：`now - pingSentAt >= 10s` | `IDLE`（随关闭复位） | `closeLocked(connection, CloseStatus.SESSION_NOT_RELIABLE, null)` |

**四个协作点精确逻辑**：

1. **就绪与关闭复位（`readyLocked` / `closeLocked`）**：
   - `readyLocked`：`connection.lastActivityAt = System.nanoTime()`，`connection.heartbeat = HeartbeatState.IDLE`；
   - `closeLocked`：`connection.heartbeat = HeartbeatState.IDLE`。

2. **定时维护检查（`maintainReadyLocked`，持 `connection.lock`）**：
   ```text
   若 heartbeat == AWAITING_PONG && now - pingSentAt >= HEARTBEAT_TIMEOUT (10s)：
     closeLocked(connection, CloseStatus.SESSION_NOT_RELIABLE, null)
     return
   否则若 heartbeat == IDLE && now - lastActivityAt >= HEARTBEAT_INTERVAL (20s)：
     connection.heartbeat = HeartbeatState.DUE
     connection.notEmpty.signal()
   ```

3. **单写线程优先发 `Ping`（`writeLoop`）**：
   ```text
   持 connection.lock：
     while (outgoing.isEmpty() && !(connection.state != State.CLOSED && connection.heartbeat == HeartbeatState.DUE)):
       connection.notEmpty.await()

     // 若连接已进入 CLOSED，优先排空关闭指令而非发 Ping
     if (connection.state != State.CLOSED && connection.heartbeat == HeartbeatState.DUE):
       connection.heartbeat = HeartbeatState.SENDING
       sendPing = true
     else:
       按既有逻辑从 outgoing 取出队头帧（含 2s 滞留 + 保底 50 条跳过逻辑）

   释放 connection.lock 后：
     若 sendPing：
       connection.socket.sendMessage(new PingMessage())
       long sentAt = System.nanoTime()
       持 connection.lock：
         if (connection.state != State.CLOSED):
           if (connection.heartbeat == HeartbeatState.SENDING_ACKED):
             // Pong 在 sendMessage 返回前已到达：本轮心跳直接闭环，绝不误入 AWAITING_PONG
             connection.heartbeat = HeartbeatState.IDLE
             connection.lastActivityAt = sentAt
           else if (connection.heartbeat == HeartbeatState.SENDING):
             connection.pingSentAt = sentAt
             connection.heartbeat = HeartbeatState.AWAITING_PONG
       continue
   ```

4. **收到 `Pong` 回调（`handlePongMessage`，持 `connection.lock`）**：
   ```text
   long now = System.nanoTime()
   if (connection.state != State.CLOSED):
     connection.heartbeat = (connection.heartbeat == HeartbeatState.SENDING)
         ? HeartbeatState.SENDING_ACKED
         : HeartbeatState.IDLE
     connection.lastActivityAt = now
   ```

**状态机正确性验证**：
- **排队超 10 秒**：`heartbeat == DUE` 时绝不会命中 `AWAITING_PONG` 超时分支；当前阻塞写一结束，`writeLoop` 下轮立即优先插队发 `Ping`（跳过所有积压弹幕）。
- **单次写卡死超 5 秒**：仍由 Tomcat `BLOCKING_SEND_TIMEOUT_PROPERTY = 5000ms` 抛异常触发关闭，分工明确。
- **`Pong` 先于 `sendMessage` 返回**：`handlePongMessage` 将 `SENDING` 推进为 `SENDING_ACKED`；`sendMessage` 返回后看到 `SENDING_ACKED` 直接复位为 `IDLE` 并刷新 `lastActivityAt`，彻底消除“先收 Pong 后置超时导致 10 秒假超时”的竞态。
- **真正失联**：`Ping` 写出完成并切入 `AWAITING_PONG`、`pingSentAt = sentAt`，若 10 秒内无 `Pong`，`maintain` 准确以 `SESSION_NOT_RELIABLE` 关闭连接。
- **单测可控性**：保留测试构造器注入 `heartbeatIntervalMillis` 与 `heartbeatTimeoutMillis`（默认 `20_000 / 10_000`），使 H1 / H2 / H3 单测在毫秒级确定性完成，无需修改既有测试语义。

---

### 3.2 前端恢复简化（`roomMessagesClient.ts` 与 `useRoomMessages.ts`）

#### 1. `frontend/src/room/roomMessagesClient.ts`
- **移除 `history_progress` 帧类型**：
  - 从 `RoomSocketFrame` 联合类型和 `decodeRoomFrame` 中删除 `history_progress`。
- **支持 `limit` 参数与动态分页校验**：
  - 调整 `requestRoomHistory` 支持传入可选 `limit`（默认 `100`，用于向上回看 `beforeSeq`；实时窗口快照传 `limit: 50`）：
    ```ts
    export type HistoryCursor = { beforeSeq: string; limit?: number } | { limit?: number }
    ```
    （或保留 `afterSeq` 类型兼容但前端调用不再使用）；
  - **关键修补**：将 [roomMessagesClient.ts#L142-L154](../../../frontend/src/room/roomMessagesClient.ts#L142-L154) 中写死的 `100` 改为 `const pageLimit = cursor?.limit ?? 100`，分别校验 `page.items.length > pageLimit` 以及 `page.nextBeforeSeq !== null && page.items.length !== pageLimit`，避免传 `limit=50` 时被误判为 `RESPONSE_INVALID`。

#### 2. `frontend/src/room/useRoomMessages.ts`
- **移除过期状态与逻辑**：
  - 删除 `latestSeen` 状态、`history_progress` 分支、`0–1500ms` 随机抖动延迟，以及 `synchronize()` 中的 `latestSeen - 20` 与 5 页 `afterSeq` 循环。
- **统一单页建窗 `synchronize(refresh)`**：
  - `ready` 与 `resync_required` 均调用同一个 `refreshHistory()`（单连接至多 1 个请求在途，期间重复触发合并为 1 次后续刷新）；
  - `synchronize` 只发 **1 次** `requestRoomHistory(sessionId, roomId, { limit: RECENT_WINDOW_LIMIT })`（即 `limit = 50`）；
  - 请求在途期间收到实时帧照常调用 `receiveMessages(frames, false)`；
  - 快照返回后：
    - 保留 `recent.value` 中序号**严格大于快照上界**（`BigInt(item.roomSeq) > BigInt(page.throughSeq)`）的新到实时帧，与权威持久快照 `page.items` 通过 `mergeMessages(..., true, RECENT_WINDOW_LIMIT)` 合并并裁至最新 `50` 条；
    - 这样既能用最新 MySQL 50 条完整校准窗口（清除重连/订阅恢复前残留的过旧记录或潜在断层），又绝不会丢掉请求在途期间刚到达的最新实时弹幕！
  - 回看模式（`reading.value`）保持现有行为：若用户正在向上翻历史，`receiveMessages` 不打断当前阅读位置，`loadOlder` 继续使用 `beforeSeq` 向上分页，失败重试同一个 `beforeSeq`。

---

### 3.3 广播组移除 `10s` 墙钟过滤与实时时钟口径统一（已实现并验证）

#### 1. 问题与动机
在移除 `history_progress` 周期补拉后，[RoomKafkaConsumerGroupRuntime.broadcast](../../../backend/liveflow-infrastructure/src/main/java/com/liveflow/infrastructure/message/RoomKafkaConsumerGroupRuntime.java#L101-L102) 中遗留的 `if (sent.plusSeconds(10).isBefore(now)) continue;` 会产生两个问题：
1. **冷清房误杀**：若房间仅发送了 1 条弹幕且恰逢 Kafka 广播组 Rebalance 耗时 `> 10s`（期间 Redis 与 WS 均未断开，不会下发 `resync_required`），该唯一弹幕会被广播组静默丢弃，在线观众无从得知。
2. **多实例跨机墙钟风险**：`sentAt` 由受理请求的实例以墙钟（`Instant.now()`）生成，在广播组所在实例再与本机 `Instant.now()` 相减，受三实例间 NTP 时钟漂移与校时回拨影响。

#### 2. 已确认设计决策
1. **彻底移除广播组 `10s` 新鲜度过滤（方案 B）**：
   - `RoomKafkaConsumerGroupRuntime.broadcast()` 仅负责解码、单条跳过毒丸消息与 Redis Pipeline 批量 `PUBLISH`，不再按 `sentAt` 丢弃消息；
   - 即使上游短暂恢复涌入大批积压消息，下游 `RoomSocketHandler` 的房间微批合包（`80ms / 20 条 / 16 KiB`）与单连接双水位丢旧保新（高水位 `100` 条 / 保底 `50` 条）会在入队侧立即兜底截断，单连接内存与扇出开销依然严格有界。
2. **明确并固化全链路时钟口径**：
   - **WS 出站队列 `2s` 滞留阈值**：继续严格使用**本机入队单调时钟（`System.nanoTime()`）**，严禁改为跨机 `sentAt`，彻底免疫多实例 NTP 时钟漂移与墙钟回拨；
   - **`sentAt` 墙钟字段**：仅用于前端展示本地时间与 MySQL 24 小时历史过期清理（天级粒度对秒级时钟偏差完全免疫）；
   - **单一背压收口**：整条实时广播链路（Kafka → Redis → WS）不再存在跨机墙钟相减逻辑，所有丢旧保新策略统一收口在 `RoomSocketHandler` 单一层次。

#### 3. 验收补充
- 单元测试验证：广播组消费到 `sentAt` 早于当前时间超过 `10s`（如 `15s` 前）的合法弹幕时，仍正常通过 Redis Pipeline 发布，不再被跳过。

---

## 4. 兼容、回滚与受影响文档

1. **协议与 API 兼容**：
   - WebSocket 仅移除服务端主动推送的 `history_progress` 帧，保留 `ready`、`message`、`messages`、`resync_required`、`error` 全部既有帧；
   - 后端 HTTP `GET /api/v1/rooms/{roomId}/messages` 继续支持 `limit`（1–100）、`beforeSeq` 以及既有 `afterSeq` / `throughSeq`，对外 HTTP 契约无破坏性变更。
2. **受影响的既有文档（实现完成后同步更新状态）**：
   - [docs/design/room-messages/v2/storage.md](../room-messages/v2/storage.md#房间频道与订阅)
   - [docs/design/room-messages/v2/api.md](../room-messages/v2/api.md#websocket-接收协议)
   - [docs/design/room-messages/v2/design.md](../room-messages/v2/design.md)
   - [openspec/specs/room-messages/spec.md](../../../openspec/specs/room-messages/spec.md)（通过 OpenSpec 变更同步主规范）

---

## 5. 验收测试矩阵

实现完成后必须通过以下验证：
1. **后端心跳单测（`RoomSocketHandlerTest`）**：
   - **H1（慢写排队超 10s 不误杀 + Ping 优先插队）**：队列前排存在慢写（累计阻塞超过心跳超时阈值，但单次写成功），`maintain` 标记 `heartbeat = DUE` 后不触发超时；慢写一结束 `writeLoop` 立即优先发出 `PingMessage`（先于后续积压弹幕），连接保持存活。
   - **H2（`Pong` 先于 `sendMessage(ping)` 返回不假超时）**：在 `sendMessage(PingMessage)` 回调内部同步调用 `handlePongMessage`，随后等待超过心跳超时阈值再调用 `maintain` → 连接**不被关闭**。
   - **H3（`Ping` 写出后真超时关闭）**：`PingMessage` 成功写出后不回复 `Pong`，等待超过心跳超时阈值调用 `maintain` → 连接以 `CloseStatus.SESSION_NOT_RELIABLE` 关闭并释放许可。
2. **后端背压与全量回归**：
   - 既有 `RoomSocketHandlerTest`（6 项丢旧保新单测）与 `RoomSocketMicroBatchTest`（4 项微批单测）全通过；
   - 更新 `AuthIntegrationTest` 移除已下线的 `notifyHistoryProgress` 断言；
   - `./mvnw clean verify` 全量 0 失败。
3. **前端验证**：
   - `requestRoomHistory(..., { limit: 50 })` 通过分页游标校验（`pageLimit = 50`）；
   - `ready` / 重连 / `resync_required` 统一只发单次 `limit=50` 请求，在途新到实时弹幕不被覆盖，最终裁至最新 50 条；
   - `npm run build`（`vue-tsc --noEmit && vite build`）0 错误通过。

---

## 6. 决策状态与后续阶段

- **文档状态**：**已实现并验证**（极简单页建窗恢复、心跳防竞态与 `enum HeartbeatState` 状态机重构均已完成并通过单元测试回归）。
- **已同步引用**：
  - [第三阶段 WS 丢旧保新分级背压设计](phase3-ws-drop-oldest-backpressure.md)（补充关联链接）
  - [直播间弹幕 V2 存储与连接资源](../room-messages/v2/storage.md#房间频道与订阅)（标注 `history_progress` 的待下线演进指向）
  - [直播间弹幕 V2 API 契约](../room-messages/v2/api.md#websocket-接收协议)（标注 `history_progress` 与恢复链路简化的待实现演进指向）
