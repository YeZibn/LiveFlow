## Why

当前 `RoomSocketHandler`（863 行）将连接接入、单连接锁与混合出站队列、心跳状态机、房间订阅与微批扇出、250ms 全局巡检 `maintain()` 以及批量会话复查全部耦合在同一类中：一次连接退出需跨 `closeLocked()`、`writeLoop()` 和 `maintain()` 三处修改两层锁；全局巡检在单线程中同步执行 Redis 退订会连带阻塞鉴权超时与心跳检查；混合出站队列迫使背压淘汰用迭代器跳过控制帧并伪造关闭哨兵；同时 `RoomMessageBroadcast` 接口注释承诺的到达保序与虚拟线程并发派发存在语义偏差。需要一次彻底的职责拆分重构，将网关恢复为清晰、可独立推理和演进的模块化结构。

## What Changes

- 将 `RoomSocketHandler` 拆分为四个职责正交、封装各自锁边界的同包组件：
  - `RoomConnection`：封装单连接锁、虚拟写线程、独立控制信号（`ready` / `HeartbeatState` / `(closeStatus, closeFrame)`）、纯弹幕 `ArrayDeque<DanmakuFrame>`（统一队头淘汰、删除 `Output` 哨兵与 `droppable`）、`Condition.awaitNanos()` 本地期限驱动（5s 鉴权超时 + 20s/10s 心跳）以及写线程 `finally` 单点退出清理（精确归还总连接与未鉴权两类许可并显式离房）。
  - `RoomFanout`：管理本实例房间表、成员集合、显式 `join` / `leave`、冷热房 `ready` 先于首帧保证、事件驱动 5s 空房延迟退订（锁外异步执行，保留代次与 `retired` 并发重入保护）以及 80ms / 20 条 / 16KB 事件驱动微批。
  - `RoomSessionRecheck`：独立承接 15s 周期、100 条/批的 Redis Pipeline 会话复查，失效/被替换时通知对应 `RoomConnection.close(...)`。
  - `RoomSocketHandler`：瘦身为 Spring WebSocket 入口协调器（名额管理、连接注册表、首帧 `auth` 票据校验与 `start()`/`stop()` 停机排空），**彻底删除 `maintain()` 全局巡检**。
- 修正 `RoomMessageBroadcast` 与 `RedisRoomMessageBroadcast` 中关于派发顺序的注释语义，明确虚拟线程并发派发下端到端展示顺序由 `roomSeq` 保证。
- 更新既有单元测试（适配移除 `maintain()` 后的事件驱动超时与独立 `RoomSessionRecheck`），补全退出名额精确归还与退订期间重入等回归覆盖，并同步更新 `docs/design/performance/phase5-ws-gateway-modular-refactoring.md` 状态。

## Capabilities

### New Capabilities

（无）

### Modified Capabilities

（无——本次为纯内部架构与生命周期重构，外部 WebSocket 协议、关闭码、背压阈值、微批参数、心跳与批量复查契约保持 100% 等价不变，已在 `.openspec.yaml` 声明 `skip_specs: true`。）

## Impact

- 后端代码：`backend/liveflow-api/src/main/java/com/liveflow/api/room/message/`（`RoomSocketHandler.java` 及新增 `RoomConnection.java`、`RoomFanout.java`、`RoomSessionRecheck.java`）
- 注释修正：`RoomMessageBroadcast.java`、`RedisRoomMessageBroadcast.java`
- 后端测试：`RoomSocketHandlerTest.java`、`RoomSocketMicroBatchTest.java`
- 设计文档：`docs/design/performance/phase5-ws-gateway-modular-refactoring.md`
