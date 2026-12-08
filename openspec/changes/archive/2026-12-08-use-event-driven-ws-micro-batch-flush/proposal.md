## Why

`RoomSocketHandler` 当前使用 `@Scheduled(fixedDelay = 25)` 的全局定时任务 `flushBatches()` 每 25 ms 扫描全部 `rooms.values()` 来触发微批窗口到期刷出。这种固定间隔轮询存在两个问题：一是 `fixedDelay` 叠加每轮刷批耗时后会引入 `0–25+ ms` 的量化延迟抖动，导致评测小窗口参数（如 `20 ms` / `40 ms`）时实际延迟严重失真；二是空房或低频场景下仍持续空转全表扫描。改为事件驱动的精确延时调度后，可在零空转的同时精确按 `batch-window-millis` 刷出。

## What Changes

- 移除 `RoomSocketHandler` 中的 `@Scheduled(fixedDelay = 25)` 全局轮询方法 `flushBatches()`，引入单线程守护 `ScheduledExecutorService`（`batchFlusher`，开启 `setRemoveOnCancelPolicy(true)`）。
- 在 `Room` 内部状态中用单调递增批次代次 `batchGeneration` 与待触发延时句柄 `ScheduledFuture<?> flushTask` 替代原 `batchOpenedAt`。
- 在 `deliver(Room, Message)` 中，仅当缓冲由空变非空且未立即触达 `batchMaxSize` / `batchMaxBytes` 时，提交精确延时 `batchWindowNanos` 的一次性刷出任务 `flushBatch(room, generation)`；后续到达的消息不重置该定时任务。
- 在 `clearPendingLocked(Room)` 中同步推进 `batchGeneration` 并对未触发的 `flushTask` 调用 `cancel(false)`，确保条数/字节提前刷出、房间退订或停机时不会触发重复或过期刷出；在 `stop()` 中调用 `batchFlusher.shutdownNow()` 释放守护线程。
- 更新 `RoomSocketMicroBatchTest` 移除手工 `flushBatches()` 调用，验证事件驱动自动精确到期刷出、提前刷出取消旧任务不重复发帧以及停机清理行为。
- 同步更新 `docs/design/performance/phase2-ws-micro-batching.md` 的实现状态标注。

## Capabilities

### New Capabilities

（无新增能力）

### Modified Capabilities

- `room-messages`: 将 `WebSocket 热点房间微批合并帧下发` 中的时间窗口刷出行为明确为事件驱动精确延时触发（由首条入队按 `batch-window-millis` 精准调度，不依赖固定周期全局轮询，提前刷出或退订停机时取消待触发任务且不重复刷出）。

## Impact

- **后端 WebSocket 接入层（`liveflow-api`）**：`RoomSocketHandler.java`。
- **单元测试（`liveflow-api`）**：`RoomSocketMicroBatchTest.java`（及任何直接调用 `flushBatches()` 的测试）。
- **设计文档**：`docs/design/performance/phase2-ws-micro-batching.md`（已在提案前更新目标方案，实现落地后同步已实现状态）。
- **外部协议 / 配置项 / 前端**：零破坏性变更，沿用既有 `batch-window-millis` / `batch-max-size` / `batch-max-bytes` 配置与 `message` / `messages` 帧协议。
