## Context

`RoomSocketHandler` 当前通过 `@Scheduled(fixedDelay = 25)` 的 `flushBatches()` 全量扫描 `rooms.values()` 触发微批到期刷出，引入 0–25+ ms 的量化延迟抖动并存在空房空转（见 `proposal.md` - Why）。本变更依据已修订的设计文档 `docs/design/performance/phase2-ws-micro-batching.md`，将其改造为事件驱动的精确延时刷出机制。

## Goals / Non-Goals

**Goals:**

- 消除 25 ms 固定周期轮询带来的量化延迟误差，使 `20 / 40 / 80 / 150 ms` 等多档窗口参数在压测与生产中精确生效。
- 在高频提前刷出（触达 `batchMaxSize` / `batchMaxBytes`）、房间退订或优雅停机时及时取消未触发任务并防止过期回调误刷下一批次。
- 零空转：无待发缓冲房间时不产生任何定时扫描开销。

**Non-Goals:**

- 不改变微批默认阈值（`80 ms / 20 条 / 16384 字节`）、`message` / `messages` 帧协议或前端解码逻辑。
- 不改变单连接 `ReentrantLock + ArrayDeque` 出站队列及丢旧保新分级背压规则。

## Decisions

1. **单线程守护 `ScheduledThreadPoolExecutor` + `setRemoveOnCancelPolicy(true)`**：
   - 使用单个守护线程执行轻量房间刷出调度（`room-batch-flusher`），开启 `setRemoveOnCancelPolicy(true)`，确保提前刷出触发 `flushTask.cancel(false)` 时立即从底层延时堆中移除节点，避免高频提前刷出导致取消任务堆积在堆中。
   - 替代方案：将 `@Scheduled(fixedDelay = 25)` 缩短为 `fixedRate = 5`。放弃原因：仍存在空转扫描与 0–5 ms 抖动，且房间数扩大后仍需全表扫描 `rooms.values()`。
2. **单调递增 `batchGeneration` + `ScheduledFuture<?> flushTask` 双重保护**：
   - 缓冲由空变非空且未立即触达容量上限时，`long generation = ++room.batchGeneration`，调度 `flushBatch(room, generation)` 并保存 `room.flushTask`。
   - `clearPendingLocked(room)` 中统一执行 `room.pending.clear()`、`room.pendingBytes = 0`、`room.batchGeneration++`，并取消 `room.flushTask`；回调 `flushBatch` 获取 `synchronized (room)` 后仅当房间有效、`!pending.isEmpty()` 且 `room.batchGeneration == expectedGeneration` 时才刷出，彻底消除“提前刷出与定时回调并发临界点”导致的误刷下一批次问题。
3. **生命周期与停机收口**：
   - 在 `RoomSocketHandler.start()` 延迟或复用调度器（注意单元测试可能仅构造一次、调用 `start()` / `stop()`；在构造器创建并在 `stop()` 调用 `batchFlusher.shutdownNow()`，若 `start()` 可能重入可按需判断 `isShutdown()` 重建）。

## Risks / Trade-offs

- [高并发下如果 `flushLocked` 内部 `dispatchFrameLocked` 遍历几千个连接耗时较长，是否会拖慢单线程 `batchFlusher`？] → `dispatchFrameLocked` 仅做微秒级内存入队（`offerLocked`），单次刷批耗时亚毫秒级；若未来单实例房间数与连接数极大，可将 `batchFlusher` 改为只负责投递到虚拟线程或扩为 2 线程，但当前单线程已足够且避免线程竞争。
- [`stop()` 后如果测试或生命周期再次 `start()`] → `start()` 中若发现 `batchFlusher == null || batchFlusher.isShutdown()` 则新建调度器，保证生命周期可安全重启。
