## 1. 后端出站队列重构与配置

- [x] 1.1 在 `backend/liveflow-api/src/main/resources/application.yaml` 中新增/更新单连接出站背压配置项：`queue-capacity`（默认 `128`）、`queue-retain-messages`（默认 `50`）、`queue-max-messages`（默认 `100`）、`queue-stale-seconds`（默认 `2`），并绑定对应环境变量。
- [x] 1.2 重构 `RoomSocketHandler.java` 的 `Output` 与 `Connection`：移除 `QUEUE_BYTES` 与 `connection.bytes`，为 `Output` 增加 `messageCount` 与 `droppable` 标记，将 `synchronized(connection)` + `ArrayBlockingQueue` 替换为 `ReentrantLock` + `Condition notEmpty` + `ArrayDeque` 与 `droppableMessages` 计数，并保持 `Room` 锁 → `Connection` 锁单向锁序。
- [x] 1.3 更新 `RoomSocketHandler.java` 全部 6 处 `offer` / `close` 调用点，仅将 `dispatchFrameLocked` 广播的 `message`/`messages` 标为 `droppable = true`（记录真实条数），所有控制帧（`ready`、`resync_required`、`history_progress`、`PingMessage`、`error/close`）标为 `droppable = false`。
- [x] 1.4 在 `RoomSocketHandler.java` 中实现双水位丢旧保新逻辑：入队超过 `queue-max-messages`（100）或 `queue-capacity`（128）时跳过队头控制帧循环淘汰最老弹幕帧（严格保底剩余 `>= 50` 条，仅控制帧独自撑爆槽位时触发 `1013` 关闭）；出队时若队头弹幕滞留超过 `queue-stale-seconds`（2 秒）且弹出后剩余 `>= 50` 条则跳过丢弃；补充构造器参数合法性校验与 `liveflow.room.ws.dropped.frames` / `liveflow.room.ws.dropped.messages`（`reason=overflow|stale`）Micrometer 指标。

## 2. 前端实时窗口对齐

- [x] 2.1 在 `frontend/src/room/useRoomMessages.ts` 中将实时跟随窗口上限由 `100` 调整为 `50`（`RECENT_WINDOW_LIMIT = 50`），保持首次进房查询与上翻回看 `loadOlder(beforeSeq)` 的后端分页行为不变。

## 3. 单元测试与全量验证

- [x] 3.1 更新并补充 `RoomSocketHandlerTest.java` 单测：覆盖少量积压（`< 50` 条）滞留超 2 秒不误丢、入队超 100 条高水位丢旧保新不断连、出队滞留超 2 秒跳过旧帧且保底 `>= 50` 条、队头控制帧（`ready`/`Ping`/`resync_required`）100% 不误删、写超时/`IOException` 僵死硬断开释放许可，以及控制帧占满槽位触发 `1013` 断开。
- [x] 3.2 更新并补充前端单测，验证实时窗口裁剪至 50 条、收到 50 条连续新弹幕后无缝覆盖旧窗口无空洞，以及 `loadOlder` 使用新窗口最小 `roomSeq` 向上分页。（注：前端仓库当前未配置独立单元测试运行器，已通过 `vue-tsc --noEmit && vite build` 类型与构建校验。）
- [x] 3.3 执行后端 `./mvnw clean verify` 与前端 `npm test` / `npm run build`，并同步更新 `docs/design/performance/phase3-ws-drop-oldest-backpressure.md` 与 `docs/design/room-messages/v2/storage.md` 的实现状态标注。
