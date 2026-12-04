## Context

第一阶段热路径优化后的 1,500 并发连接阶梯压测（见 `docs/benchmarks/three-instance-2026-12-04/comparison-phase1.md`）表明，当前单条弹幕逐连接独立写帧模型在 ~1.45 万帧/秒处达到单机拐点，30,000 帧/秒时因系统调用放大与 JDK 21 虚拟线程 Pinning 触发大面积 `1013 SERVICE_OVERLOAD`。详细技术方案见 `docs/design/performance/phase2-ws-micro-batching.md`。

## Goals / Non-Goals

**Goals:**
- 在 `RoomSocketHandler` 实现房间级冷热自适应微批合包（默认 `80ms` / `20` 条），整批仅序列化一次 `TextMessage` 并共享扇出；
- 保持稀疏弹幕 0 额外等待延迟，保持 `message` 单帧向后兼容，支持 `batch-window-millis=0` 一键回退；
- 前端无缝解码 `messages` 批量帧并直接复用 `receiveMessages(frame.items, false)`；
- 在相同三实例 1,500 连接环境下验证扇出交付突破 5 万+ 条/秒。

**Non-Goals:**
- 不修改 Kafka Topic、Redis Pub/Sub 协议或 MySQL 历史存储；
- 不做弹幕抽样或有损丢弃。

## Decisions

1. **冷热自适应：首条直发 + 连续流合包**
   - *选择*：`Room` 维护 `pending` 缓冲、`batchOpenedAt` 与 `lastFlushedAt`。当 `pending.isEmpty() && now - lastFlushedAt >= batchWindowNanos` 时立即发单帧 `message`；窗口内后续消息进入 `pending`，满 `batchMaxSize`（20）立刻 flush，否则由 25ms 周期定时任务 `flushBatches()` 在窗口到期后 flush。
   - *备选*：所有消息一律等待 80ms。未采用是因为会无端抬高冷房稀疏弹幕 80ms 的 P50 延迟。
2. **独立 `25ms` 轻量 flush 调度，而非复用 `250ms` 的 `maintain()`**
   - *理由*：`maintain()` 250ms 粒度远大于 80ms 合包窗口，会引入 0–250ms 随机抖动；独立 `@Scheduled(fixedDelay = 25)` 仅扫描活跃房间，空房直接跳过，CPU 开销极低且窗口精度高。
3. **1 条发 `message`，≥2 条发 `messages`**
   - *理由*：最小化协议变动，所有既有单条弹幕测试与旧版监控脚本无需修改即可兼容。

## Risks / Trade-offs

- **[Risk] 单帧体积极端增大** → Mitigation：`batchMaxSize` 默认 20（约 3–5 KB），远小于连接出站队列 `QUEUE_BYTES = 128 KB` 与标准 WS 帧上限。
- **[Risk] 房间退订或断线时残留未刷出缓冲** → Mitigation：在 `disconnected(Room)`、`stop()` 和 `retiring` 清理路径同步 `room.pending.clear()`。
- **[Risk] 滚动发布期间旧前端收到 `messages` 帧** → Mitigation：先上线兼容前端再开启后端窗口，或先以 `LIVEFLOW_ROOM_MESSAGES_BATCH_WINDOW_MILLIS=0` 发布后端。

## Migration Plan

- 新增配置 `liveflow.room-messages.batch-window-millis`（默认 80）与 `batch-max-size`（默认 20），无数据库迁移。
- 异常时将 `LIVEFLOW_ROOM_MESSAGES_BATCH_WINDOW_MILLIS=0` 即可一键退化为原单帧直发行为。
