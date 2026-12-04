# LiveFlow 三实例基准压测与性能瓶颈分析报告

- **测试日期**：2026-12-04
- **测试架构版本**：弹幕 V2 简化链路（Redis Lua 入口定序 + Kafka `accepted` 幂等直发 + 广播/历史双独立消费组）
- **测试目标**：验证三实例对等部署下的连接承载、跨实例广播扇出、多房间并发写入/读取 QPS 与数据落库一致性，并结合实测数据定位代码级性能瓶颈，为下一阶段性能优化提供基线对照。
- **优化设计方案**：[第一阶段热路径性能优化设计](../../design/performance/phase1-hot-path-optimization.md)（已确认，待实现）

---

## 1. 测试环境与配置基线

### 1.1 运行拓扑与资源规格

| 组件 | 规格 / 部署方式 | 关键配置 |
| --- | --- | --- |
| 宿主机 | macOS，10 核 CPU | 压测客户端、3 个 JVM 实例与 Docker 中间件运行于同一宿主机 |
| LiveFlow 应用集群 | 3 个独立 JVM 实例（`node-1:18081`、`node-2:18082`、`node-3:18083`） | `-Xms256m -Xmx512m`，`spring.profiles.active=local` |
| MySQL | Docker `mysql:8.4.13`（`127.0.0.1:13306`） | HikariCP 默认 `maximum-pool-size=10`，`connection-timeout=3000ms` |
| 业务 Redis | Docker `redis:8.2.11-alpine`（`127.0.0.1:16379`） | 开启 AOF，承载会话、定序、去重、冷却与 Pub/Sub |
| 房间缓存 Redis | Docker `redis:8.2.11-alpine`（`127.0.0.1:16380`） | `maxmemory=64mb`、`allkeys-lfu`；QPS 压测阶段开启 `LIVEFLOW_ROOM_CACHE_ENABLED=true` |
| Kafka | Docker `apache/kafka:4.3.2` KRaft 单节点（`127.0.0.1:19092`） | `accepted` 主题 **6 分区**，幂等生产者 `acks=all` |

### 1.2 安全与限流约束（全程保持生产默认规则）
- 所有 HTTP 请求均携带真实 `lf_session` Cookie、`Origin`、`X-Session-Id` 与 `X-CSRF-TOKEN`；
- 所有 WebSocket 连接均通过 `POST /ws-ticket` 换取 Redis `GETDEL` 一次性票据并完成首帧 `auth` 鉴权；
- 全程保留真实业务规则：单账号 10 秒发送冷却（`cooldown-millis=10000`）、单实例 WS 连接上限 512、出站队列上限（64 帧 / 128 KB / 2 秒滞留剔除）、Session 15 秒定时复查。

---

## 2. 压测场景与实测数据总览

### 2.1 场景一：低负载基线与限流验证（30 并发连接）
- **压测方式**：每实例 10 条 WS 连接（共 30 条），30 个独立账号以 20 条/秒持续发送 5 秒（共 100 次请求，触发单账号 10 秒冷却）。
- **实测结果**：
  - 建连耗时：0.60 s（Ticket P50 `10.0 ms` / P99 `86.2 ms`；握手 P50 `18.2 ms` / P99 `136.3 ms`）。
  - 受理与冷却：30 次成功受理（202），70 次精准命中 `429:MESSAGE_RATE_LIMITED`。
  - **基线延迟**：HTTP 受理 P50 **`19.7 ms`** / P95 `62.4 ms` / P99 `87.9 ms`；端到端广播（HTTP 发送 → 跨实例 WS 收到）P50 **`27 ms`** / P95 `119 ms` / P99 **`136 ms`**。
  - 一致性：900 / 900 次 WS 交付（100% 送达，0 重复），30 / 30 条连续落库（`room_seq` 1–30，0 丢失）。

### 2.2 场景二：单房间 900 并发 WebSocket 高扇出压测
- **压测方式**：3 个独立 Worker 线程分别向 3 个实例建立 300 条连接（共 **900 条并发连接**，均加入同一房间）；主线程以不同账号轮询三实例发送弹幕。

| 子场景 | 发送速率与时长 | 并发连接 | 异常断连 | 预期交付 / 实际交付 | 有效扇出速率 | 端到端广播延迟 | MySQL 落库 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **稳定满交付（推荐基线）** | **15 条/秒 × 16 秒**（240 条） | 900 | **0** | **216,000 / 216,000（100%）** | **13,422 条/秒** | min `27 ms` / P50 **`319 ms`** / P99 `1,900 ms` | **240 / 240（0 丢失）** |
| **高扇出临界（客户端解析饱和）** | 24 条/秒 × 10 秒（240 条） | 900 | **0** | 216,000 / 174,157（80.6%*） | 16,573 条/秒 | min `95 ms` / P50 `4,609 ms` | **240 / 240（0 丢失）** |
| **过载背压验证** | 30 条/秒 × 20 秒（600 条） | 900 | 168–599（慢连接被背压剔除） | 523,622（单进程客户端峰值） | 峰值 25,784 条/秒 | 客户端排队 > 7 s | **100% 受理消息 0 丢失** |

> *注：24 条/秒场景中 0 异常断连、0 错误，80.6% 为压测脚本在发完后仅等待 2 秒即关闭连接所致，原因在于单机同跑的 Node.js `undici` 客户端解析吞吐上限约 16,500 帧/秒，低于 21,600 帧/秒的到达速率导致客户端侧线性排队。*

- **900 连接建连延迟（稳定组）**：Ticket 签发 P50 **`11.0 ms`** / P95 `22.0 ms` / P99 **`43.3 ms`**；完整 WS 握手 P50 **`20.5 ms`** / P95 `37.3 ms` / P99 **`76.5 ms`**。

### 2.3 场景三与场景四：多房间并发写 QPS 与只读接口 QPS（开启 `room-cache`）
- **压测方式**：开启 `LIVEFLOW_ROOM_CACHE_ENABLED=true`，初始化 8,000 个独立账号与 **6 个房间**（打满 Kafka 6 分区），分别以 **60 并发**轮询压测三实例。

| 接口与场景 | 并发度 | 压测时长 | 成功数 / 失败数 | 实测 QPS | P50 延迟 | P95 延迟 | P99 延迟 | 备注 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **弹幕写入** `POST /api/v1/rooms/{roomId}/messages` | 60 | 10.15 s | 1,422 / 6（`503`） | **140.1 QPS** | 328.5 ms | 799.1 ms | 2,180.0 ms | 含预热共 **1,428 / 1,428 条在 969 ms 内全部落库，0 丢失** |
| **房间详情读** `GET /api/v1/rooms/{roomId}` | 60 | 8.08 s | 3,750 / **0** | **463.9 QPS** | **84.8 ms** | 296.5 ms | 1,401.8 ms | 全程 **0 失败** |
| **历史分页读** `GET /api/v1/rooms/{roomId}/messages` | 60 | 8.75 s | 804 / 12（`503`） | **91.9 QPS** | 495.4 ms | 1,368.6 ms | 1,719.4 ms | 单次返回最近 100 条完整弹幕 |

---

## 3. 压测过程中验证通过的关键容错机制

1. **房间缓存旁路模式的 MySQL 回源保护生效**：未开启 `room-cache` 时，单批 60 条并发建连直接触发 `RoomSourceBudget`（单实例 `source-burst=6 / source-concurrency=4`），返回 `503:ROOM_MESSAGES_UNAVAILABLE` 保护 MySQL 不被打爆；平滑建连或开启 `room-cache` 后恢复顺畅。
2. **慢连接出站背压机制生效**：在 30 条/秒高扇出导致客户端消费滞后时，`RoomSocketHandler` 按 2 秒滞留/128 KB 队列上限主动以 `SERVICE_OVERLOAD` 剔除慢连接，未拖垮服务端内存、未影响 Kafka 消费与历史落库。
3. **跨实例一致性与幂等落库可靠**：所有压测轮次中，广播端 **0 重复交付**，历史消费组 **0 丢失、0 冲突**，且高并发写入（1,428 条）在停压后 **1 秒内**完全追平入库。

---

## 4. 代码级性能瓶颈深度剖析

结合压测数据（写入 140 QPS、历史读 92 QPS 伴随偶发 503、房间详情读 464 QPS、900 连接扇出延迟升至 319 ms），逐层核对热路径代码后，确认存在以下 **5 个代码级性能问题**：

### 瓶颈 1：发送弹幕热路径每次同步查 MySQL 昵称 + Hikari 连接池默认偏小（最核心）
- **代码定位**：
  - `backend/liveflow-core/src/main/java/com/liveflow/core/room/message/RoomMessageService.java:152`（`sender = profiles.read(scope.userId()).displayName();`）
  - `backend/liveflow-api/src/main/resources/application.yaml:22-24`（仅配置了 `connection-timeout: 3000`，未配置 `maximum-pool-size`，沿用 HikariCP 默认值 `10`）
- **问题分析**：
  - 即便开启了 `room-cache` 避免查房走库，每一笔 `POST /messages` 仍需同步回查 MySQL（`users` + `user_profiles`）获取发送者显示名，使本应纯内存（Redis + Kafka）的高速写入链路退化为同步 DB 链路。
  - 单实例 10 条 DB 连接在 60 并发写入 + 历史消费组批写 + 历史查询混跑时出现明显排队，直接压低写入 QPS（140 QPS）并在尾延迟超过 3 秒时触发 `503`（写 6 次、历史读 12 次）。
- **优化方向**：
  - 增加 `userId -> displayName` 的 Redis 短期缓存（资料更新时同步刷新/删除缓存），让弹幕写入热路径彻底脱离 MySQL；
  - 按实际并发度将 Hikari `maximum-pool-size` 调整至 20–30，并与慢查询超时配合观测。

### 瓶颈 2：历史读接口 `GET /messages` 每次开启只读事务并串行执行 3 条 SQL
- **代码定位**：
  - `backend/liveflow-core/src/main/java/com/liveflow/core/room/message/RoomHistoryService.java:133-156`
- **问题分析**：
  - 每次 `GET /messages` 都在 `REPEATABLE_READ` 只读事务内串行执行 3 次 MySQL 查询：查阻断表 `protection.blockedRooms(...)` → 查水位表 `mapper.state(roomId)` → 查 100 条历史 `mapper.latest/range(...)`，外加开启/提交事务，单次 HTTP 请求独占连接往返 MySQL 4–5 次。
  - 在 60 并发下历史读仅达到 **91.9 QPS**（P50 495 ms），成为连接池消耗大户。
- **优化方向**：
  - `room_message_processing_blocks` 阻断表极少变动，可增加 1–2 秒本地内存短缓存（或随消费者心跳刷新），避免每次读请求查表；
  - 针对无游标的首屏最近 100 条查询，可考虑短期只读缓存或在非严格事务路径减少不必要往返。

### 瓶颈 3：`GET /rooms/{roomId}` 未走 `room-cache`，实际直连 MySQL
- **代码定位**：
  - `backend/liveflow-core/src/main/java/com/liveflow/core/room/service/RoomService.java:70-72`（`readDetails` 直接调用 `rooms.findDetails(roomId)`）
- **问题分析**：
  - 当前 `room-cache` 仅缓存了房间存在性布尔值（服务于 `exists()`），房间详情页接口 `GET /api/v1/rooms/{roomId}` 仍每次直查 MySQL 关联表。
  - 压测测得的 463.9 QPS 实际是三实例直连 MySQL 的吞吐，尚未发挥独立缓存 Redis 的价值。
- **优化方向**：
  - 将房间详情（标题、房主显示名、创建时间）纳入 `room-cache`（复用现有的防击穿租约与回源预算），预计读 QPS 可提升至数千级。

### 瓶颈 4：弹幕发送入口多了一次可合并的 Redis 往返
- **代码定位**：
  - `backend/liveflow-core/src/main/java/com/liveflow/core/room/message/RoomMessageService.java:143`（`admission.findQueued`）
  - `backend/liveflow-core/src/main/java/com/liveflow/core/room/message/RoomMessageService.java:168`（`admission.claim`）
- **问题分析**：
  - 99.9% 的正常首次发送请求会串行执行 4 次 Redis 往返：`findQueued`（查 `{userId}` 槽）→ `claim` Lua（写 `{userId}` 槽）→ `nextSequence` Lua（写 `{roomId}` 槽）→ `markAccepted`（回写 `{userId}` 槽）。
  - `findQueued` 与 `claim` 均落在同一 `{userId}` 哈希槽，拆分调用平白多出一次串行 RTT。
- **优化方向**：
  - 将只读去重命中检查并入 `claim` Lua 脚本（命中既有 `accepted`/`pending` 记录直接返回原信息，不消耗冷却），单次发送减少 1 次串行 Redis 往返。

### 瓶颈 5：高扇出广播逐帧写系统调用 + 定时 Session 复查逐连接查 Redis
- **代码定位**：
  - `backend/liveflow-api/src/main/java/com/liveflow/api/room/message/RoomSocketHandler.java:279-290`（`deliver` 同步遍历入队）
  - `backend/liveflow-api/src/main/java/com/liveflow/api/room/message/RoomSocketHandler.java:445-448`（每 15 秒逐连接起虚拟线程单条 `HGET` Redis 复查会话）
  - `backend/liveflow-api/src/main/java/com/liveflow/api/room/message/RoomSocketHandler.java:506-528`（`writeLoop` 逐条 `sendMessage`）
- **问题分析**：
  - 在 900 连接、15–24 条/秒场景下，每条消息对所有连接各自触发 `synchronized(member)` 入队与独立 `socket.sendMessage` 阻塞写，端到端 P50 延迟从 30 连接时的 27 ms 上升到 900 连接时的 319 ms。
  - 在线连接每 15 秒独立向 Redis 发起单条 `HGET`，高连接规模下会产生大量零散小包请求。
- **优化方向**：
  - 热点房间支持微批合并下发（如 50–100 ms 窗口聚合为多条弹幕的批量帧，或 `writeLoop` 批量 drain 写出），显著减少锁竞争与 TCP write 次数；
  - 将 `recheck` 改为按批次（如每批 100 连接）通过 Redis Pipeline 批量复查。

---

## 5. 建议优化优先级路线图

| 优先级 | 优化项 | 预计改动量 | 预期收益 |
| --- | --- | --- | --- |
| **P0** | 发送者显示名 Redis 缓存 + 调大 Hikari 连接池 | 小 | 弹幕写入热路径脱离 MySQL，写入 QPS 预计提升 **3–5 倍**，消除 60 并发下的连接池 503 |
| **P0** | 阻断表本地短缓存（1–2 s） | 很小 | 减少 `GET /messages` 每次 1 次 DB 查询，显著降低历史读延迟与连接池占用 |
| **P1** | 合并 `findQueued` 与 `claim` Lua 脚本 | 小 | 每次正常发送减少 1 次串行 Redis RTT，降低 P50/P99 受理延迟 |
| **P1** | `GET /rooms/{roomId}` 接入 `room-cache` | 中 | 房间详情读彻底走缓存，读 QPS 预计由 464 提升至 **2,000+ QPS** |
| **P2** | WS 热点微批合并帧 + Session 复查 Pipeline 批处理 | 中 | 大幅降低高扇出场景（千级连接）下的 CPU、锁竞争与端到端尾延迟 |
