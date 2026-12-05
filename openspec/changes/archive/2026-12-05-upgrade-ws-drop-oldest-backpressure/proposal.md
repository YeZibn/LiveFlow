## Why

当前 WebSocket 单连接出站背压采用一刀切的 Fail-Fast 策略（队列超 64 帧、128 KiB 或出队滞留超 2 秒即直接返回 `1013` 断开连接），在公网弱网抖动 2–3 秒时容易踢断大量观众并诱发集中重连风暴，且 `128 KiB` 字节限制与前端实时窗口脱节。需要将单连接背压升级为与前端实时窗口对齐的「丢旧保新」分级策略，在保障服务端内存有界可控与控制帧零丢失的同时避免弱网频繁断连。

## What Changes

- **后端出站队列升级为「丢旧保新」双水位分级背压**：
  - 移除单连接 `128 KiB` 字节上限与 `connection.bytes` 计数（单条弹幕已受入口 100 码点硬限约束，条数上限天然给出更紧的堆内存上界）。
  - 区分不可丢弃控制帧（`ready`、`resync_required`、`history_progress`、`PingMessage`、`error/close`）与可丢弃实时弹幕帧（`message`、`messages`，记录真实弹幕条数 `messageCount`）。
  - 采用双水位滞回：入队高水位默认 `100` 条（允许短时抖动零丢帧）、保底条数默认 `50` 条（对齐前端实时窗口）、出队滞留阈值 `2` 秒；仅在淘汰队头旧弹幕帧后队列剩余弹幕仍 `≥ 50` 条时执行入队淘汰或出队跳过，确保控制帧永不误丢、少量积压绝不误删、丢旧后送达前端的最新连续弹幕无缝覆盖旧窗口（零中间空洞）。
  - 仅在 Tomcat `5` 秒阻塞写超时、`IOException`、心跳超时或不可丢弃控制帧独自撑爆物理帧槽（默认 `128` 帧）时强制断开连接。
  - 将每连接锁与队列从 `synchronized` + `ArrayBlockingQueue` 升级为 `ReentrantLock` + `Condition` + `ArrayDeque`，支持跳过队头控制帧精准淘汰旧弹幕并消除 Java 21 虚拟线程 `pinning` 风险。
  - 新增可配置项（`queue-capacity`、`queue-retain-messages`、`queue-max-messages`、`queue-stale-seconds`）与 Micrometer 软丢弃计数指标（`liveflow.room.ws.dropped.frames` / `liveflow.room.ws.dropped.messages`，按 `reason=overflow|stale` 区分）。
- **前端实时窗口对齐**：
  - 将前端弹幕面板实时跟随窗口从 `100` 条调整为 `50` 条（`RECENT_WINDOW_LIMIT = 50`），与后端保底淘汰水位严格一致；历史分页接口与上翻回看（`beforeSeq`）保持不变。

## Capabilities

### New Capabilities

（无）

### Modified Capabilities

- `room-messages`: 更新「本机同房间实时分发」中的慢连接背压语义（从一刀切关闭升级为按前端 50 条窗口对齐的帧分级丢旧保新 + 僵死硬断开），并更新「房间弹幕面板与恢复」中的实时跟随窗口上限（从最近 100 条调整为最近 50 条）。

## Impact

- **后端代码与配置**：`backend/liveflow-api/src/main/java/com/liveflow/api/room/message/RoomSocketHandler.java`、`backend/liveflow-api/src/main/resources/application.yaml`、`backend/liveflow-api/src/test/java/com/liveflow/api/room/message/RoomSocketHandlerTest.java`
- **前端代码与测试**：`frontend/src/room/useRoomMessages.ts` 及对应前端单测
- **协议与存储**：WebSocket 帧格式、Kafka 主题契约、Redis 键空间与 MySQL 表结构均无破坏性变更
- **设计参考**：`docs/design/performance/phase3-ws-drop-oldest-backpressure.md`
