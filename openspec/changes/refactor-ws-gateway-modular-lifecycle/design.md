## Context

参见 `proposal.md` 与权威设计文档 [phase5-ws-gateway-modular-refactoring.md](../../../docs/design/performance/phase5-ws-gateway-modular-refactoring.md)。当前 `RoomSocketHandler` 在 863 行内同时持有连接表、单连接锁、房间表与房间锁，并由单一 250ms `@Scheduled` `maintain()` 方法串行巡检全部状态与同步执行 Redis 退订。

## Goals / Non-Goals

**Goals:**
- 按“接入编排 / 单连接写出与心跳 / 房间订阅与微批 / 批量会话复查”拆分为四个独立同包类，严禁跨类访问锁与可变内部字段。
- 彻底消除混合出站队列与关闭哨兵，使背压淘汰逻辑收口为单一队头淘汰判断。
- 彻底删除 `maintain()`，使三类期限（连接鉴权与心跳、房间 5s 退订与 80ms 微批、15s 批量会话复查）各归其主且互不阻塞。
- 将连接退出清理单点收口至 `RoomConnection.writeLoop()` 的 `finally`，确保许可精确释放一次且显式离房。

**Non-Goals:**
- 不改动任何外部 WebSocket 帧格式、关闭码、背压阈值（`128 / 100 / 50 / 2s`）、微批阈值（`80ms / 20 / 16KB`）或心跳时长（`20s / 10s`）。
- 不调整 Redis Pub/Sub 通道命名、Kafka 消费或前端逻辑。

## Decisions

1. **四组件职责与单向依赖**
   - `RoomSocketHandler` 仅持有接入名额、`connections` 注册表并编排 Spring WebSocket 回调；
   - `RoomConnection` 封装单连接私有 `ReentrantLock + Condition`、`LifecycleState`、`HeartbeatState`、待写 `readyRoomId`、终态 `(closeStatus, closeFrame)`、纯弹幕 `ArrayDeque<DanmakuFrame>` 及专属虚拟写线程；
   - `RoomFanout` 封装 `rooms` Map、单房间 `synchronized(room)`、显式 `join`/`leave`、事件驱动 5s 延迟退订（锁外虚拟线程执行 Redis `unsubscribe`，保留代次与 `retired` future 防并发重入）及 80ms 事件驱动微批（单线程守护 `ScheduledThreadPoolExecutor` + `batchGeneration`）；
   - `RoomSessionRecheck` 独立调度 100 条/批 Redis Pipeline 复查，结果通过 `RoomConnection.close(...)` 通知连接。
2. **控制信号与弹幕队列彻底拆分 + 写线程固定优先级**
   - 写线程按 `关闭(先写 closeFrame 再退出) → 首个 ready → 到期 Ping → 弹幕(含 2s 滞留淘汰)` 选下一步，取到动作后立即 `unlock()` 再执行网络 I/O；
   - `outgoing` 仅存 `DanmakuFrame`，删除 `Output` 包装与 `droppable`，入队超 100 条/128 槽与出队超 2s 均复用同一“丢队头且剩余 ≥ 50 条”判断。
3. **删除 `maintain()`，以 `Condition.awaitNanos()` 驱动单连接本地期限**
   - 写线程空闲时按距下一次鉴权/心跳期限的剩余纳秒挂起；繁忙时在每次写完后检查期限；`beginAuthenticating` 与 `markReady` 均校验 5s 鉴权截止，防迟到订阅激活已超时连接。
   - **时序取舍**：若 `Pong` 在某次阻塞写期间超时，写线程会在本次写结束后（最晚受 5s 容器写超时约束）立即处理关闭；若未来需独立于写线程的硬中断，可外挂共享定时器只投递关闭信号。
4. **单点退出清理与许可精确释放一次**
   - `RoomConnection` 内置 `unauthPermitHeld` / `totalPermitHeld` 标记，在连接锁内翻转 `true → false` 才执行归还回调；`writeLoop()` 的 `finally` 唯一执行物理关连接、注销注册表、显式 `fanout.leave` 与兜底归还剩余许可。

## Risks / Trade-offs

- [重构范围覆盖连接、房间、测试三层，易引入并发边界回归] → 按“先 `RoomConnection` → 再 `RoomFanout` + `RoomSessionRecheck` → 最后删 `maintain()`”分阶段落地，用既有 `RoomSocketHandlerTest` + `RoomSocketMicroBatchTest`（重点验证 `ready` 先于首帧、早到 `Pong`、慢连接隔离、名额只归还一次、退订期重入）及后续 10,000 连接同参数回归压测兜底。
- [既有单测依赖手工调用 `handler.maintain()` 触发超时与复查] → 鉴权与心跳超时用例改为注入短超时毫秒由 `awaitNanos()` 自动触发；会话复查用例改为调用独立 `RoomSessionRecheck.recheckDue()`。
