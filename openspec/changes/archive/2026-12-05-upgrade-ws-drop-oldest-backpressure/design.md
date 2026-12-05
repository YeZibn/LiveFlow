## Context

详见 `proposal.md` 的背景与动机及已确认的权威设计稿 `docs/design/performance/phase3-ws-drop-oldest-backpressure.md`。

核心约束：
- 入口校验 `RoomMessageService.normalize` 已限制单条弹幕正文 `≤ 100` 码点（单条 JSON 最坏 `≤ 650 B`，常规 `~220–300 B`），且同房间 `RoomSocketHandler.dispatchFrameLocked` 所有连接共享同一不可变 `TextMessage` 引用。
- `RoomSocketHandler` 中仅有 `dispatchFrameLocked`（含关闭微批直发与 `flushLocked` 批量下发）产生可丢弃弹幕帧；其余 `ready`、`resync_required`、`history_progress`、`PingMessage` 与 `close` 均为不可丢弃控制帧。
- 前端 `useRoomMessages.ts` 的 `receiveMessages` 按 `roomSeq` 合并排序并执行 `slice(-limit)`，不会因实时帧缺号主动触发历史接口请求；上翻回看仅在用户触发 `loadOlder` 时以当前最小 `roomSeq` 作为 `beforeSeq` 查询 MySQL。

## Goals / Non-Goals

**Goals:**
- 将前端实时跟随窗口与后端出站保底水位统一对齐为 `W = 50` 条，保证任何触发丢旧后的送达结果都能完整覆盖前端窗口、消除中间空洞，并与 MySQL `beforeSeq` 回看无缝衔接。
- 以「弹幕条数双水位（入队高水位 `100` 条 + 出队 `2s` 滞留裁至 `≥ 50` 条）」替代原 `128 KiB` 字节限流与一刀切 `1013` 踢断，兼顾短时抖动零丢帧与持续弱网自愈降级。
- 严格隔离控制帧与弹幕帧，并用 `ReentrantLock` + `Condition` + `ArrayDeque` 替换 `synchronized` + `ArrayBlockingQueue`，支持跳过队头控制帧精准淘汰旧弹幕并消除虚拟线程 pinning 隐患。

**Non-Goals:**
- 不修改 WebSocket 下行帧协议字段、Kafka 主题契约、Redis Pub/Sub 通道或 MySQL 历史存储。
- 不更改房间级微批合并窗口（`80 ms / 20 条 / 16 KiB`）与后端历史分页默认页大小（100 条/页）。

## Decisions

### 1. 移除 `128 KiB` 字节上限，改以弹幕条数锚定内存上界
- **决策**：移除 `QUEUE_BYTES` 与 `connection.bytes`，由 `queue-max-messages`（默认 `100`）与 `queue-retain-messages`（默认 `50`）直接控制出站队列深度。
- **理由**：单条弹幕受入口 100 码点硬限（最坏 `≤ 650 B`），即使加上单个满批余量（`119` 条）最坏体量仅 `~75 KiB`（常规 `~25–30 KiB`），且同房共享 `TextMessage` 对象；移除字节限流后内存上界更紧，且避免了长弹幕提前撞字节上限导致队列装不下 50 条而在前端产生空洞。
- **替代方案**：保留 `128 KiB` 并在截断不足 50 条时补发 `resync_required`。因引入额外控制分支且收益为负，不采纳。

### 2. 双水位滞回（高水位 `100` 条 / 保底 `50` 条 / 滞留 `2s`）
- **决策**：入队允许缓冲至 `100` 条零丢帧，超限时从队头跳过控制帧淘汰最老弹幕帧（保底剩余 `≥ 50` 条）；出队若队头弹幕滞留 `> 2s` 且弹出后剩余 `≥ 50` 条则直接跳过丢弃。
- **理由**：相比单水位（入队即裁至 50 条，热点房 100 条/秒下仅 0.5 秒抖动就会丢帧），双水位允许热点房扛住约 1 秒瞬时抖动实现 100% 完整交付，同时在持续慢消费下迅速裁回前端一屏所需的最新 50 条。

### 3. 每连接改为 `ReentrantLock + Condition + ArrayDeque` 并维持单向锁序
- **决策**：替换原 `synchronized(connection)` + `ArrayBlockingQueue`，在 `Connection` 内以 `ReentrantLock` + `Condition notEmpty` 保护 `ArrayDeque<Output>` 与 `int droppableMessages`；全链路维持 `synchronized(room)` → `connection.lock` 单向加锁，网络 I/O（`sendMessage` / `close`）均在锁外执行。
- **理由**：`ArrayBlockingQueue` 仅支持从队头 `poll()`，无法跳过队头控制帧淘汰后续旧弹幕；`ArrayDeque` 可在锁内 O(1) 跳过极少数控制帧精准移除最老 `droppable` 帧，同时 `Condition.await()` 规避 Java 21 虚拟线程 `synchronized` pinning。

### 4. 配置项与观测指标扩展
- **决策**：在 `application.yaml` 新增 `queue-capacity`（默认 `128`）、`queue-retain-messages`（默认 `50`）、`queue-max-messages`（默认 `100`）、`queue-stale-seconds`（默认 `2`），并在 `RoomSocketHandler` 增加 `liveflow.room.ws.dropped.frames` 与 `liveflow.room.ws.dropped.messages`（均带 `reason=overflow|stale` 标签）；保留原有测试便捷构造器。
- **理由**：`queue-capacity` 上调至 `128` 可保证在关闭微批（每帧 1 条）时也能完整容纳 `100` 条高水位与控制帧余量；新指标使线上弱网降级比例可观测。

## Risks / Trade-offs

- **[Risk] 持续极慢连接（每 3–4 秒仅消费 1 帧）不触发 5 秒写超时，长期保持在线** → **Mitigation**：每轮出队自动丢弃 2 秒前的旧帧、仅下发最新一批，自然实现弱网自适应降频，且单连接内存严格锁定在 100 条内；一旦完全僵死超过 5 秒或 30 秒无 Pong 立即硬断开释放 FD。
- **[Risk] 既有 `RoomSocketHandlerTest` 中校验“队列满/2s 滞留触发 `1013` 关闭”的用例将不再匹配新行为** → **Mitigation**：同步更新既有慢连接测试并补充 6 项覆盖丢旧保新、控制帧保护、少量不丢与僵死硬断开的单元测试。
- **[Risk] `maxQueuedMessages` 被误配为小于 `retainMessages` 或非正整数** → **Mitigation**：在 `RoomSocketHandler` 构造器启动期 Fail-Fast 校验 `queueCapacity >= 1 && retainMessages >= 1 && maxQueuedMessages >= retainMessages && queueStaleSeconds >= 1`。

## Migration Plan

- 协议向后兼容，可按标准滚动方式发版；所有新配置项均提供安全默认值（`128 / 50 / 100 / 2`）。
- 回滚方式：可通过环境变量放大 `LIVEFLOW_ROOM_MESSAGES_QUEUE_MAX_MESSAGES` 与 `LIVEFLOW_ROOM_MESSAGES_QUEUE_STALE_SECONDS` 临时放宽丢弃灵敏度，或直接回退至上一版本镜像。
