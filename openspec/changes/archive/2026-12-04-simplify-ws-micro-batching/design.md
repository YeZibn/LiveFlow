## Context

本变更基于 `docs/design/performance/phase2-ws-micro-batching.md` 的修订版，将现有 `RoomSocketHandler` 的房间微批逻辑从“冷房首条直发 + 连续流合包”简化为统一的 Kafka Producer 式（`linger.ms + batch.size`）微批模型，并补充批次字节上限。

## Goals / Non-Goals

**Goals:**
- 移除 `Room.lastFlushedAt` 与冷房直发特殊分支，所有消息走统一入队与 Flush 路径；
- 新增 `batch-max-bytes`（默认 `16384`）与 `Room.pendingBytes`，避免极端长弹幕组合导致单帧过大；
- 保持 `message`/`messages` 帧格式与前端零改动兼容。

**Non-Goals:**
- 不修改前端代码或既有 WebSocket 下行协议；
- 不改变 25ms `flushBatches()` 调度器与 `batch-window-millis=0` 直发回退能力。

## Decisions

1. **统一微批路径，移除冷房首条直发**
   - *理由*：80ms 处于人眼 100–150ms 感知阈值内，去除冷热隐式判断后状态更少、行为更可预测，且空闲房间突发 2–3 条弹幕也可直接合包为 1 帧。
2. **以无额外分配的保守上界估算单条字节数**
   - *选择*：`item.content().length() * 3 + item.senderName().length() * 3 + 160`（Java `char` 在 UTF-8 中最多占 3 字节，代理对占 2 `char` = 4 字节 < 6 字节，故 `length * 3 + 160` 是零分配的严格保守上界）。
   - *理由*：避免在入队阶段提前做 JSON 序列化，保持整批仅在 Flush 时序列化一次。

## Risks / Trade-offs

- **[Trade-off] 空闲房间单条弹幕增加约 80–105 ms 等待** → 在人眼无感范围内，换取更低代码复杂度与突发弹幕合包率；如需零延迟可随时配置 `batch-window-millis=0`。
