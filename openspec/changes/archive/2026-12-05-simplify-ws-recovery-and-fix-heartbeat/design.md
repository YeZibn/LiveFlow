## Context

详见 `proposal.md` 的动机与已确认设计稿 `docs/design/performance/phase4-ws-recovery-simplification-and-heartbeat-fix.md`。

核心约束与现状：
- 第三阶段已将前端实时窗口与后端丢旧保底水位统一对齐为 `50` 条（`100 / 50 / 2s / 128` 双水位滞回），且后端 `RoomSocketHandler` 已迁移至每连接 `ReentrantLock + Condition + ArrayDeque`。
- `RoomSocketHandler.notifyHistoryProgress()` 是当前唯一使用 `RoomHistoryService` 与 `history_progress` 帧的位置；前端 `roomMessagesClient.ts` 对历史分页的校验中硬编码了 `100`，传入 `limit=50` 时需同步改为按实际 `pageLimit` 校验。

## Goals / Non-Goals

**Goals:**
- 将实时读/收模型收敛为「WebSocket 推实时，MySQL 查历史，连接/订阅就绪用一页 50 条历史建立窗口」，彻底删除定时 `history_progress` 轮询与前端多页 `afterSeq` 自动追赶。
- 独立修正连接层心跳 `Ping` 的排队误杀与 `Pong` 先于返回竞态，使排队、写阻塞和已发出待应答三个阶段彻底解耦。

**Non-Goals:**
- 不引入 `historyVersion`、房间级 50 条摘要或网关单飞快照缓存。
- 不修改后端 HTTP `GET /api/v1/rooms/{roomId}/messages` 的参数支持（保持 `limit`、`beforeSeq` 与既有 `afterSeq`/`throughSeq` 向后兼容）或写入落库链路。

## Decisions

### 1. 移除 `history_progress` 与多页追赶，统一单页 `limit=50` 快照恢复
- **决策**：后端删除 `notifyHistoryProgress()`、`HistoryFrame`、`lastHistoryProgress` 及 `RoomSocketHandler` 对 `RoomHistoryService` 的依赖（保留历史接口及持久化不变）；前端移除 `history_progress`、`latestSeen`、`latestSeen - 20` 与 5 页 `afterSeq` 循环，在 `ready` 与 `resync_required` 统一发单次 `requestRoomHistory(..., { limit: 50 })`，并以快照为基础保留 `roomSeq > throughSeq` 的在途新实时弹幕后裁至 50 条。
- **理由**：与 50 条前端窗口严格一致，消除每 3 秒全房间轮询 DB 与多页无效查库；在线偶发缺单条的取舍明确（继续看直播，需要时上翻或重连查 MySQL）。
- **替代方案**：引入 `historyVersion` + 50 条窗口摘要 + 单飞缓存以追求在线绝对零缺口。需要新增数据库字段、定时摘要计算和前后端同口径哈希核对，复杂度高、收益低于极简模型，故放弃。

### 2. 动态校验 `requestRoomHistory` 的 `pageLimit`
- **决策**：在 `roomMessagesClient.ts` 中允许 `requestRoomHistory` 传入 `limit`（默认 `100` 供上翻使用，实时建窗传 `50`），并将 `page.items.length > 100` 与 `page.items.length !== 100` 改为按 `pageLimit` 校验。
- **理由**：避免 `limit=50` 且 `nextBeforeSeq !== null` 时触发误报 `RESPONSE_INVALID`。

### 3. 写线程优先发 `Ping` + `pingInFlight / pongReceivedInFlight` 防竞态状态机
- **决策**：在 `Connection` 中用 `lastActivityAt`、`pingSentAt`、`pingDue`、`pingInFlight`、`pongReceivedInFlight`、`awaitingPong` 替代原 `lastPing` + `awaitingPong`；`maintainReadyLocked` 仅在 `!awaitingPong && !pingDue && !pingInFlight` 且满间隔时置 `pingDue = true` 并唤醒 `writeLoop`；`writeLoop` 优先插队发出 `PingMessage`，并在 `sendMessage` 返回后才根据 `pongReceivedInFlight` 决定立即完成本轮还是以 `sentAt` 开启 `awaitingPong` 10 秒倒计时。
- **理由**：彻底区分“排队”“单次写阻塞（5s Tomcat 超时）”与“已写出等待 Pong（10s）”；同时彻底规避 `Pong` 在 `sendMessage(ping)` 返回前就到达导致的假超时。构造器增加测试可控的 `heartbeatIntervalMillis` / `heartbeatTimeoutMillis`（默认 `20_000 / 10_000`）以便毫秒级确定性单测。

## Risks / Trade-offs

- **[Risk] 在线期间偶发漏收单条弹幕（如 101 晚于 102 落库或上游 10s 新鲜度过滤）不会在当前窗口自动补齐** → **Mitigation**：已明确接受该取舍；写入可靠性与 MySQL 历史完整性不受影响，观众上翻回看或重连即可从 MySQL 读到完整历史。
- **[Risk] `RoomSocketHandler` 移除 `RoomHistoryService` 构造器参数会影响 `RoomSocketHandlerTest`、`RoomSocketMicroBatchTest` 与 `AuthIntegrationTest`** → **Mitigation**：同步更新三处测试（`AuthIntegrationTest` 移除已下线的 `notifyHistoryProgress` 断言，保留 `history.progress` 自身持久进度测试）。

## Migration Plan

- 前后端一起发版（移除 `history_progress` 下发与解码）；即便灰度期间老前端连新后端，由于不再收到 `history_progress` 且 `ready`/`resync_required` 保持兼容，完全平滑无报错。
