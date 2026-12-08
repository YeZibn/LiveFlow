## 1. 后端事件驱动微批调度改造

- [x] 1.1 在 `RoomSocketHandler` 中引入单线程守护 `ScheduledThreadPoolExecutor`（开启 `setRemoveOnCancelPolicy(true)`），并在 `start()` / `stop()` 中做好生命周期管理与 `shutdownNow()` 清理
- [x] 1.2 将 `Room` 内部状态中的 `batchOpenedAt` 替换为单调递增代次 `batchGeneration` 与 `ScheduledFuture<?> flushTask`，并在 `clearPendingLocked` 中取消旧任务与推进代次
- [x] 1.3 移除 `@Scheduled(fixedDelay = 25)` 的 `flushBatches()`，改造 `deliver` 与新增 `flushBatch(Room, long)` 实现首条入队按 `batchWindowNanos` 精确延时调度与代次防重刷

## 2. 测试与设计文档同步

- [x] 2.1 更新 `RoomSocketMicroBatchTest`，移除手工 `flushBatches()` 调用，验证事件驱动自动精确到期刷出、提前刷出取消旧定时任务不重复发帧、以及 `stop()` 清理
- [x] 2.2 运行后端单元测试验证 `RoomSocketMicroBatchTest` 与 `RoomSocketHandlerTest` 全通过
- [x] 2.3 同步更新 `docs/design/performance/phase2-ws-micro-batching.md` 的文档状态为已实现
