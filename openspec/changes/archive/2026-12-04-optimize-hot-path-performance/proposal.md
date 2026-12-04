## Why

在 2026-12-04 的三实例基准压测中（900 并发连接、6 分区 Kafka、开启 `room-cache`），虽然验证了 21.6 万次消息 100% 零重复交付与 0 落库丢失，但也暴露出多处代码级热路径瓶颈：6 房间 60 并发写入仅 140.1 QPS（每次发送仍同步回查 MySQL 昵称且 Hikari 默认连接池仅 10 条，触发偶发 `503`）、历史读每次在事务内多跑一次阻断表查询（91.9 QPS）、`GET /api/v1/rooms/{roomId}` 未命中 `room-cache` 仍在直查 MySQL（463.9 QPS），以及 900 连接每 15 秒逐连接单独查 Redis 复查会话。本变更在**不修改任何对外 HTTP/WebSocket 协议和前端代码**的前提下，系统性消除这 5 处后端热路径瓶颈。

## What Changes

- **发送者显示名 Redis 缓存 + Hikari 连接池调优（O1）**：新增 `UserDisplayNameCache` 端口与 Redis 实现，使弹幕发送热路径通过缓存读取发送者显示名（缓存异常透明降级直查 MySQL，用户保存资料后同步刷新/失效缓存）；显式调优 HikariCP 默认 `maximum-pool-size=25`、`minimum-idle=5`。
- **历史阻断表本地短缓存（O2）**：在 `RoomProcessingBlocks` 维护 `volatile` 不可变快照（默认 TTL `1500ms`，可通过 `liveflow.room-messages.v2.block-cache-millis` 配置，设为 `0` 关闭），本机写入新阻断时立即失效，消除 `GET /messages` 每次请求额外查阻断表的开销。
- **移除弹幕发送前置 `findQueued` 冗余 RTT（O3）**：复用 `claim-message.lua` 内置的 `ACCEPTED`/`CONFLICT`/`PENDING` 原子裁决，删除正常发送路径入口处多余的一次 Redis `HMGET`，仅保留异常降级分支中的 `findQueued` 兜底。
- **房间详情读取接入共享 `room-cache`（O4）**：新增 `RoomDetailsStore` 端口与基于独立 `room-cache` Redis 的实现（复用连接池与 `RoomSourceBudget`），为 `GET /api/v1/rooms/{roomId}` 提供正/负缓存、同机并发防击穿合并、创建提交后预热、房主改名失效及缓存故障自动降级。
- **WebSocket 定时 Session 复查改为 Redis Pipeline 批处理（O5）**：在 `AuthSessionStore` 新增 `checkCurrentBatch` 批量复查接口（`AuthSessionRepository` 使用 `executePipelined` 一次往返批量 `HGET`），`RoomSocketHandler.maintain()` 按每批 ≤ 100 条连接批量复查，语义与单条复查完全等价。

## Capabilities

### New Capabilities

（无新增对外能力）

### Modified Capabilities

- `room-messages`: 弹幕发送路径接入发送者显示名缓存并复用 `claim` 原子去重；历史查询阻断校验支持可配置本地短缓存；WS 定时会话复查改为批量管道校验。
- `room-creation`: 房间详情读取 `GET /api/v1/rooms/{roomId}` 接入共享 `room-cache`，支持正/负缓存、创建预热、房主改名失效与缓存异常降级。

## Impact

- **后端代码**：`liveflow-core`（`UserDisplayNameCache`、`UserProfileService`、`RoomMessageService`、`RoomDetailsStore`、`RoomService`、`AuthSessionStore`）、`liveflow-infrastructure`（`RedisUserDisplayNameCache`、`RoomProcessingBlocks`、`RoomCacheRedis`、`RoomDetailsRepository`、`RoomExistenceRepository`、`AuthSessionRepository`）、`liveflow-api`（`RoomSocketHandler`、`application.yaml`）。
- **外部协议与前端**：无任何 HTTP/WebSocket 协议或前端代码变更，完全向后兼容。
- **验证方式**：补充对应单元测试、执行全量单元与集成测试，并在相同三实例环境下运行对比压测。
