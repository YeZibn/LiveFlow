# LiveFlow 第五阶段设计：WebSocket 网关职责拆分与事件驱动生命周期重构

- **文档状态**：已实现并验证（四组件职责拆分、纯弹幕队列、`awaitNanos()` 本地期限驱动、删除 `maintain()` 与广播顺序注释修正均已落地并通过 15 项单元测试回归）
- **关联设计**：[第二阶段 WS 房间级微批合并帧](phase2-ws-micro-batching.md) · [第三阶段 WS 丢旧保新分级背压](phase3-ws-drop-oldest-backpressure.md) · [第四阶段实时恢复简化与心跳状态机](phase4-ws-recovery-simplification-and-heartbeat-fix.md) · [直播间弹幕 V2 设计总纲](../room-messages/v2/design.md)
- **关联规格**：[room-messages 规格](../../../openspec/specs/room-messages/spec.md#requirement-本机同房间实时分发)

---

## 1. 背景与当前痛点（现状基线）

当前 [RoomSocketHandler.java](../../../backend/liveflow-api/src/main/java/com/liveflow/api/room/message/RoomSocketHandler.java) 已膨胀至 **863 行**，集连接接入、单连接锁与出站队列、心跳状态机、房间订阅与退订、房间级微批合并、全局巡检与会话复查于一体。虽然心跳字段已收拢为 `enum HeartbeatState`，但核心结构性复杂度仍体现在以下 4 处：

| 位置 | 当前实现现状 | 工程痛点 |
| --- | --- | --- |
| **跨多处改同一连接状态** | `closeLocked()` 先置 `CLOSED`、清空队列并插入关闭哨兵；`writeLoop` 负责物理关闭和归还总连接许可；`maintain()` 巡检再顺手清理 `room.members` | 一次连接退出横跨 3 段代码与两层锁（`connection.lock` 与 `synchronized(room)`），阅读与排错成本极高，存在名额泄漏或重复归还隐患。 |
| **全局 250ms 上帝巡检 `maintain()`** | 每 250ms 依次扫描全量连接（鉴权超时、心跳间隔/超时、会话复查）与全量房间（空房超时清理），并在巡检线程内直接同步调用 Redis 退订 | 一旦 Redis 退订变慢，同一线程上的鉴权超时判定与心跳保活全部连带延后；空房与空闲连接持续空扫浪费 CPU。 |
| **混合出站队列与哨兵帧** | `ready`（每连接至多 1 次）、终态 `error`/关闭码与高频弹幕帧混装在同一个 `ArrayDeque<Output>`（带 `droppable`、可空 `frame`、可空 `closeStatus`） | 淘汰旧弹幕时必须用迭代器扫描跳过控制帧；关闭时必须伪造一个写线程可能永远取不到的关闭哨兵项。 |
| **广播顺序契约与实现偏差** | [RoomMessageBroadcast.java](../../../backend/liveflow-core/src/main/java/com/liveflow/core/room/message/RoomMessageBroadcast.java#L6) 注释承诺“按 Redis 收到顺序调用”，但 [RedisRoomMessageBroadcast.java](../../../backend/liveflow-infrastructure/src/main/java/com/liveflow/infrastructure/message/RedisRoomMessageBroadcast.java#L142) 将每条消息派发给独立虚拟线程 | 房间锁仅保证入批串行，无法保证多条虚拟线程抢锁顺序严格等于 Redis 到达顺序；虽然前端按 `roomSeq` 升序合并，但服务端淘汰的是最早入队帧，需将接口契约表述准确。 |

---

## 2. 重构目标与非目标

### 2.1 目标
1. **四组件职责正交拆分**：将 `RoomSocketHandler` 拆分为 `RoomSocketHandler`、`RoomConnection`、`RoomFanout`、`RoomSessionRecheck` 四个同包协作类，彻底消除跨组件直接操作内部锁与内部字段的耦合。
2. **控制信号与弹幕队列彻底分离**：删除 `Output` 哨兵包装类与 `droppable` 标志，出站双端队列只存纯弹幕帧，入队与出队复用同一条队头淘汰规则。
3. **彻底删除 `maintain()` 全局巡检**：鉴权/心跳期限由单连接写线程 `Condition.awaitNanos()` 自管；空房 5s 退订与 80ms 微批由房间事件驱动；会话 15s 复查由独立批处理调度器执行。
4. **单点退出清理**：所有连接关闭后的物理断连、注销注册表、显式离房、归还两类许可统一收口在 `RoomConnection.writeLoop()` 退出路径执行唯一一次。
5. **外部行为与性能零退化**：对外 WebSocket 协议、关闭码、背压参数（`128 / 100 / 50 / 2s`）、微批参数（`80ms / 20 条 / 16KB`）与心跳语义（`20s / 10s`）100% 保持不变。

### 2.2 非目标
- 不修改 Kafka 生产/消费、Redis Pub/Sub 通道命名、MySQL 历史存储与前端协议；
- 不调整背压阈值或微批默认参数（重构验收阶段须沿用相同参数做同口径对照，不将结构重构与调参混为一谈）。

---

## 3. 四组件架构与职责边界

```mermaid
flowchart LR
    WS["Spring WebSocket / 客户端"] <--> H["RoomSocketHandler<br/>(接入名额 / 连接表 / 首帧鉴权)"]
    H -->|"创建 & 注册"| C["RoomConnection<br/>(单连接锁 / 写虚拟线程 / ready / 心跳 / 纯弹幕队列 / 单点退出清理)"]
    H -->|"鉴权通过 join"| F["RoomFanout<br/>(房间表 / 成员集合 / Redis 订阅与 5s 延迟退订 / 80ms 微批扇出)"]
    C -->|"退出 finally 显式 leave"| F
    F -->|"单次序列化帧 enqueueDanmaku"| C
    R["RoomSessionRecheck<br/>(15s 周期 / 100条批 Redis Pipeline)"] -->|"失效/替换 close()"| C
    R -.->|"读取已就绪连接快照"| H
```

| 组件 | 持有状态与锁边界 | 核心职责 |
| --- | --- | --- |
| **`RoomSocketHandler`** | 总连接名额（`connectionLimit`）、未鉴权名额（`unauthenticated`）、`connections` 注册表 | 承接 Spring WebSocket 生命周期回调（建连、收文本帧、收 `Pong`、断连通知）；解析首帧 `auth` 并调用 `RoomTicketService.redeem`，校验通过后委托 `RoomFanout.join(...)`；管理 `start()` / `stop()` 停机排空。 |
| **`RoomConnection`** | 连接私有 `ReentrantLock` + `Condition`、生命周期态、待写 `readyRoomId`、`HeartbeatState`、终态 `(closeStatus, closeFrame)`、纯弹幕 `ArrayDeque<DanmakuFrame>`、许可持有标记 | 封装单连接所有状态与专属虚拟写线程 `writeLoop()`；锁内仅做纳秒级状态读写，所有网络写出在锁外执行；用 `Condition.awaitNanos()` 自管 5s 首帧鉴权超时与 20s/10s 心跳；退出 `finally` 单点完成物理关闭、注销、显式离房与精确一次归还许可。 |
| **`RoomFanout`** | `rooms` Map、单房间锁 `synchronized(room)`、单线程守护 `ScheduledThreadPoolExecutor`（微批刷出 + 5s 空房退订） | 管理本实例房间成员集合与 Redis Pub/Sub 订阅生命周期；保证冷/热房均先为成员登记 `ready` 再允许广播入队；承接事件驱动微批（80ms / 20 条 / 16KB）单次序列化并扇出至成员连接；最后一位成员显式离房后预约 5s 延迟退订，实际退订在锁外执行。 |
| **`RoomSessionRecheck`** | 独立 `@Scheduled` 调度入口、`AuthSessionStore` | 周期性从已就绪连接中收集到期连接，按最多 100 条/批调用 `AuthSessionStore.checkCurrentBatch`（Redis Pipeline）；发现会话失效、被替换或存储不可用时直接调用对应 `RoomConnection.close(...)`。 |

---

## 4. 核心详细设计

### 4.1 `RoomConnection`：控制信号与纯弹幕队列分离 + 单点退出清理

#### 1. 内部状态与数据结构
- **纯弹幕帧**：`record DanmakuFrame(TextMessage frame, long queuedAt, int messageCount) {}`，不再携带 `droppable` 与 `closeStatus`。
- **独立控制信号**（全部受私有 `lock` 保护，不入 `outgoing` 队列）：
  - `LifecycleState state`：`PENDING → AUTHENTICATING → READY → CLOSED`；
  - `String pendingReadyRoomId`：房间确认订阅后登记待写 `ready` 帧（写完即清空，每连接至多发 1 次）；
  - `HeartbeatState heartbeat`：`IDLE / DUE / SENDING / SENDING_ACKED / AWAITING_PONG`；
  - `CloseStatus closeStatus` + `TextMessage closeFrame`：仅记录**第一次**关闭请求，后续重复关闭直接忽略；
  - `boolean unauthPermitHeld` + `boolean totalPermitHeld`：在锁内由 `true → false` 翻转时触发归还回调，确保两类名额在任意并发路径下**精确释放一次**。

#### 2. 统一队头淘汰规则（入队与出队复用同一逻辑）
因为 `outgoing` 中只包含可丢弃弹幕帧，不再需要迭代器跳过控制帧：
```java
// 入队侧：超 100 条高水位或超 128 物理帧槽时，尝试淘汰队头（保持剩余 >= 50 条）
private void evictOnOfferLocked() {
    while (queuedMessages > maxQueuedMessages || outgoing.size() > queueCapacity) {
        DanmakuFrame head = outgoing.peekFirst();
        if (head == null || queuedMessages - head.messageCount() < retainMessages) {
            if (outgoing.size() > queueCapacity) {
                requestCloseLocked(CloseStatus.SERVICE_OVERLOAD, null);
            }
            return;
        }
        outgoing.pollFirst();
        queuedMessages -= head.messageCount();
        metrics.recordDroppedOverflow(head.messageCount());
    }
}

// 出队侧：队头滞留 > 2s 且丢弃后剩余仍 >= 50 条，直接淘汰队头继续取下一帧
private DanmakuFrame pollFreshDanmakuLocked(long now) {
    while (!outgoing.isEmpty()) {
        DanmakuFrame head = outgoing.pollFirst();
        queuedMessages -= head.messageCount();
        if (now - head.queuedAt() > queueStaleNanos && queuedMessages >= retainMessages) {
            metrics.recordDroppedStale(head.messageCount());
            continue;
        }
        return head;
    }
    return null;
}
```
> **语义说明**：服务端的 `50` 条是待发弹幕队列的淘汰保底水位，前端的 `50` 条是实时展示窗口，两者各司其职、互不耦合。

#### 3. 写线程调度优先级与 `Condition.awaitNanos()` 本地期限驱动
`writeLoop()` 每轮持锁按固定优先级决策，**取到动作后立即 `unlock()` 再执行网络 I/O**：
1. **检查本地期限**：
   - 若 `state == PENDING || state == AUTHENTICATING` 且 `now - openedAt >= authTimeoutNanos`（5s）→ 触发 `requestCloseLocked(CloseStatus.POLICY_VIOLATION, null)`；
   - 若 `state == READY`：
     - `heartbeat == AWAITING_PONG` 且 `now - pingSentAt >= heartbeatTimeoutNanos`（10s）→ `requestCloseLocked(CloseStatus.SESSION_NOT_RELIABLE, null)`；
     - `heartbeat == IDLE` 且 `now - lastActivityAt >= heartbeatIntervalNanos`（20s）→ 推进 `heartbeat = DUE`。
2. **按优先级选择本轮动作**：
   - **① 关闭（最高优先）**：`closeStatus != null` → 取出 `closeFrame` 与 `closeStatus`，解锁后若 `closeFrame != null` 则先写出终态错误帧，随后直接 `break` 跳出循环进入 `finally` 统一清理；
   - **② 首个 `ready`**：`pendingReadyRoomId != null` → 取出并清空，解锁后写出 `{"type":"ready","roomId":...}`（确保 `ready` 严格先于首条实时弹幕）；
   - **③ 到期 `Ping`**：`heartbeat == DUE` → 切 `heartbeat = SENDING`，解锁后写出 `PingMessage`，返回后二次拿锁根据 `SENDING_ACKED / SENDING` 切 `IDLE` 或 `AWAITING_PONG`（记录 `pingSentAt`）；
   - **④ 弹幕帧**：调用 `pollFreshDanmakuLocked(now)` 取出一帧，解锁后写出；
   - **⑤ 无事可做**：计算距下一次本地期限（5s 鉴权截止 / 20s 心跳间隔 / 10s Pong 超时）的剩余纳秒 `waitNanos`，调用 `condition.awaitNanos(waitNanos)` 卸载虚拟线程等待唤醒或到期。
3. **鉴权完成与订阅确认的双重防线**：`beginAuthenticating()` 与 `markReady(roomId)` 内部同样检查 `now - openedAt >= authTimeoutNanos`，防止迟到的 Redis 订阅确认把已超时的连接重新激活。
4. **单点退出清理（`finally`）**：
   - 物理关闭 `socket.close(finalCloseStatus)`（吞掉已关闭 I/O 异常）；
   - 执行注入的 `onExit` 回调：从 `connections` 注册表移除 → 若已加入房间则显式调用 `fanout.leave(roomId, this)` → 归还仍持有的 `unauthPermitHeld` 与 `totalPermitHeld`。

> **明确的时序取舍**：若 `Pong` 超时恰好发生在某次阻塞写 `sendMessage()` 期间，写线程会在本次写结束后（最晚受 Tomcat 5s 阻塞写超时约束）立即在下一轮写前判定超时并关闭。若未来需要完全独立于写线程的超时中断，可额外挂载共享定时器只向连接投递关闭信号，无需恢复全局巡检。

---

### 4.2 `RoomFanout`：显式入房/离房 + 事件驱动退订与微批

1. **显式 `join(roomId, connection)`**：
   - 在 `synchronized(room)` 内将连接加入 `room.members` 并取消已预约的 5s 空房退订任务（`room.retireTask.cancel(false)`）；
   - 若房间正在执行退订（`room.retiring == true`），通过 `room.retired.thenRunAsync(() -> join(roomId, connection), Thread::startVirtualThread)` 等旧订阅注销完成后再重新入房注册；
   - 若房间已就绪（`room.ready == true`），在同一把房间锁内直接调用 `connection.markReady(roomId)`（因持房间锁，此时尚无新微批可扇出给它，天然保证 `ready` 先于首条弹幕）；
   - 若房间尚未订阅，递增 `room.subscriptionGeneration`，由虚拟线程异步向 `RoomMessageBroadcast` 发起订阅；收到 `onSubscribed` 回调且校验代次匹配后，在房间锁内将 `room.ready = true` 并为所有等待成员调用 `markReady(roomId)`。
2. **显式 `leave(roomId, connection)`**：
   - 由 `RoomConnection.writeLoop()` 退出 `finally` 唯一触发；
   - 在 `synchronized(room)` 内移除成员；仅当 `room.members.isEmpty()` 时，按 5s 延迟向 `ScheduledThreadPoolExecutor` 预约退订任务（记录 `retireGeneration`）；
   - 5s 到期后若房间仍为空且代次匹配，标记 `room.retiring = true`、清空微批缓冲并从 `rooms` 表摘除，随后**在锁外交给虚拟线程执行 Redis `unsubscribe`**，完成后 `room.retired.complete(null)`。
3. **事件驱动微批（80ms / 20 条 / 16KB）**：
   - 沿用已实现的 `ScheduledThreadPoolExecutor`（`setRemoveOnCancelPolicy(true)`）+ `batchGeneration` 防重刷机制，保留首条入队精确延时、提前满批取消旧任务与停机 `shutdownNow()` 清理。
   - 刷出时单次 JSON 序列化为 `TextMessage`，遍历当前 `room.members` 调用 `member.enqueueDanmaku(frame, messageCount)`。

---

### 4.3 `RoomSessionRecheck`：独立批量会话复查

- 独立 `@Scheduled(fixedDelay = 250)` 任务（可由单测直接调用 `recheckDue()`），不再夹杂心跳、鉴权超时与空房清理。
- 遍历已就绪连接快照，收集 `now - lastCheck >= recheckInterval` 且未在复查中的连接，按每批最多 **100 个**切分，通过虚拟线程异步调用 `AuthSessionStore.checkCurrentBatch(...)`（Redis Pipeline）：
  - `ACTIVE`：刷新 `lastCheck` 并清除 `checking` 标志；
  - `INACTIVE` / `REPLACED`：调用 `connection.close(CloseStatus.POLICY_VIOLATION, errorFrame)`；
  - 存储不可用：调用 `connection.close(CloseStatus.SERVER_ERROR, unavailableFrame)`。

---

### 4.4 `RoomMessageBroadcast` 顺序契约修正

- 更新 [RoomMessageBroadcast.java](../../../backend/liveflow-core/src/main/java/com/liveflow/core/room/message/RoomMessageBroadcast.java#L6) 与 [RedisRoomMessageBroadcast.java](../../../backend/liveflow-infrastructure/src/main/java/com/liveflow/infrastructure/message/RedisRoomMessageBroadcast.java#L142) 注释：明确单条消息经独立虚拟线程脱离 Netty EventLoop 派发，房间锁保证入批与扇出串行安全，但不强承诺与 Redis 到达顺序严格一致；端到端展示顺序以消息自带的 `roomSeq` 为准（前端按 `roomSeq` 升序去重合并）。

---

## 5. 端到端链路验收场景

1. **正常进房与零自动历史查询**：观众 A 刷新进房 → `RoomSocketHandler` 校验一次性 `ws-ticket` → `RoomFanout.join` 触发冷房 Redis 订阅 → 订阅确认后 `RoomConnection` 先写出 `ready` 再写出实时弹幕，刷新不拉历史。
2. **慢连接隔离与丢旧保新**：同房间观众 B 遭遇弱网，`B.outgoing` 触发 100 条高水位或 2s 滞留队头淘汰（保底 50 条），A 的推送完全不受影响。
3. **慢写期间心跳保活与早到 `Pong`**：B 的写线程在当前慢写结束后优先插队发 `Ping`，写出返回后才切 `AWAITING_PONG` 计 10s 超时；若 `Pong` 在 `sendMessage` 返回前到达，`SENDING → SENDING_ACKED → IDLE` 闭环不误杀。
4. **会话顶号踢出**：B 切换设备登录 → `RoomSessionRecheck` 批量 Pipeline 查出 `REPLACED` → 调用 `B.close(1008, errorFrame)` → B 写线程发出终态错误帧后物理断连并在 `finally` 中显式 `fanout.leave` 与归还名额。
5. **空房延迟退订与重连抢占**：最后一位观众离房后预约 5s 退订；若 5s 内有新观众进房则取消退订复用订阅；若退订已开始则新观众等待 `retired` 完成后重新订阅。

---

## 6. 分步落地顺序与回归验收

1. **阶段 1**：抽出 `RoomConnection`（封装单连接锁、写虚拟线程、控制信号、纯弹幕队列、`awaitNanos()` 超时与单点 `finally` 清理）。
2. **阶段 2**：抽出 `RoomFanout`（显式 `join`/`leave`、事件驱动 5s 延迟退订与 80ms 微批）与 `RoomSessionRecheck`（100 条/批 Pipeline 复查），彻底删除 `maintain()`。
3. **阶段 3**：修正 `RoomMessageBroadcast` 顺序注释。
4. **验证清单**：
   - 单元测试：`RoomSocketHandlerTest` + `RoomSocketMicroBatchTest` 全量通过，重点覆盖：`ready` 先于首帧、慢连接不拖累快连接、早到 `Pong`、关连接名额精确归还一次、退订期间重新进房。
   - 性能回归：在 `ubuntu-wsl` 16 核三实例沿用相同参数（`80ms / 20 条 / 16KB / 1024`）跑 `10,000 × 200/s` 与 `10,000 × 280/s` 对照，确认吞吐、交付率与延迟零退化。
