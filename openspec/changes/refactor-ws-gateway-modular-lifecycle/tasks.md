## 1. 抽出单连接组件 `RoomConnection`

- [x] 1.1 新建 `RoomConnection.java`，封装单连接私有 `ReentrantLock + Condition`、`LifecycleState`、`HeartbeatState`、独立控制信号（`pendingReadyRoomId`、`(closeStatus, closeFrame)`）及纯弹幕 `ArrayDeque<DanmakuFrame>`（移除 `Output` 哨兵与 `droppable`）
- [x] 1.2 在 `RoomConnection` 中实现统一队头淘汰规则（入队 100 条 / 128 槽与出队 2s 滞留共用剩余 ≥ 50 条判断）、`Condition.awaitNanos()` 本地鉴权与心跳期限驱动、以及 `writeLoop()` 退出 `finally` 单点清理（含 `unauthPermitHeld` / `totalPermitHeld` 精确释放一次）

## 2. 抽出 `RoomFanout` 与 `RoomSessionRecheck` 并瘦身 `RoomSocketHandler`

- [x] 2.1 新建 `RoomFanout.java`，承接本实例房间表、显式 `join` / `leave`、冷热房 `ready` 先于首帧保证、事件驱动 5s 空房锁外退订（含代次与 `retired` 重入保护）及 80ms / 20 条 / 16KB 事件驱动微批
- [x] 2.2 新建 `RoomSessionRecheck.java`，承接 15s 周期、每批最多 100 个连接的 Redis Pipeline 批量会话复查并通知对应 `RoomConnection.close(...)`
- [x] 2.3 重构 `RoomSocketHandler.java` 委托 `RoomConnection`、`RoomFanout` 与 `RoomSessionRecheck`，彻底删除 `maintain()` 全局巡检并保持 `start()` / `stop()` 停机排空语义
- [x] 2.4 修正 `RoomMessageBroadcast.java` 与 `RedisRoomMessageBroadcast.java` 中关于派发顺序的注释语义

## 3. 测试适配、回归验证与文档同步

- [x] 3.1 更新 `RoomSocketHandlerTest.java` 与 `RoomSocketMicroBatchTest.java`（适配移除 `maintain()` 后的事件驱动超时与独立 `RoomSessionRecheck`），补全 `ready` 先于首帧、慢连接不拖累快连接、早到 `Pong`、关连接名额精确归还一次及退订期重入验证
- [x] 3.2 运行后端单元测试验证 `RoomSocketHandlerTest` 与 `RoomSocketMicroBatchTest` 全通过
- [x] 3.3 同步更新 `docs/design/performance/phase5-ws-gateway-modular-refactoring.md` 文档状态为已实现并验证
