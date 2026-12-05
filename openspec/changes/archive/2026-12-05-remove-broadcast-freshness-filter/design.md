## Context

详见 `proposal.md` 与已确认设计稿 `docs/design/performance/phase4-ws-recovery-simplification-and-heartbeat-fix.md` 第 3.3 节。

## Goals / Non-Goals

**Goals:**
- 移除 `RoomKafkaConsumerGroupRuntime.broadcast()` 中基于跨机 `sentAt` 墙钟的 10 秒新鲜度硬跳过，消除冷清房 Rebalance 误杀与多实例时钟漂移隐患。
- 将整条实时链路的丢旧保新统一收口至 `RoomSocketHandler` 单一层次（基于本机单调时钟 `System.nanoTime()` 与 `100 / 50 / 2s` 双水位）。

**Non-Goals:**
- 不改变 WS 出站队列 `2s` 本机单调时钟滞留阈值或 `sentAt` 用于前端展示及 MySQL 24 小时过期清理的用途。

## Decisions

- **直接移除 `sent.plusSeconds(10).isBefore(now)`（方案 B）**：相比在广播组额外维护按房间/批次的分级新鲜度过滤（方案 C），直接删除 2 行墙钟过滤最简洁、零跨机时钟依赖；上游突发积压恢复时，下游房间微批（`80ms / 20 条 / 16 KiB`）与连接高水位（`100` 条）天然兜底内存与扇出压力。

## Risks / Trade-offs

- **[Risk] 广播组长时间停摆恢复后，Kafka 中积压的旧弹幕会短暂经 Redis Pipeline 下发** → **Mitigation**：下游 WS 出站队列高水位 `100` 条会在入队侧立刻丢旧保新、保证内存有界；若需长期故障恢复跳过积压，可通过运维重置广播消费组位点至 `latest`。
