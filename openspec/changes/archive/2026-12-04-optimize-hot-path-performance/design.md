## Context

本变更是基于 2026-12-04 三实例压测基线（参见 `docs/benchmarks/three-instance-2026-12-04/report.md`）发起的第一阶段纯后端热路径性能优化，详细方案见 `docs/design/performance/phase1-hot-path-optimization.md`（Motivation 见 `proposal.md`）。

核心约束：
- 保持所有 HTTP/WebSocket 接口契约、错误码、前端逻辑与既有安全/限流语义 100% 不变；
- 独立 `room-cache` Redis 仅承载可从 MySQL 重建的房间缓存，业务 Redis 承载会话、显示名缓存与弹幕定序；
- 所有新增缓存均须具备异常自动降级直查主存储的能力。

## Goals / Non-Goals

**Goals:**
- 消除 `POST /api/v1/rooms/{roomId}/messages` 热路径的同步 MySQL 查询与冗余 Redis RTT，并扩大 Hikari 默认连接池容量；
- 消除 `GET /api/v1/rooms/{roomId}/messages` 每次请求重复查阻断表的开销；
- 使 `GET /api/v1/rooms/{roomId}` 真正命中独立 `room-cache`（含预热、负缓存、同机 singleflight 与改名失效）；
- 将 `RoomSocketHandler` 每 15 秒逐连接 `HGET` 复查改为按批（≤ 100）Redis Pipeline 批查。

**Non-Goals:**
- 不修改 WebSocket 协议帧格式（热点房间微批聚合帧归入第二阶段按需评估）；
- 不改变房间存在性缓存与业务 Redis 的物理隔离策略；
- 不放宽账号 10 秒冷却、CSRF、验证码或单会话约束。

## Decisions

1. **发送者显示名缓存归属业务 Redis + `UserDisplayNameCache` 端口（O1）**
   - *选择*：在 `liveflow-core` 定义 `UserDisplayNameCache`，在 `liveflow-infrastructure` 用业务 `StringRedisTemplate` 实现，Key 为 `{env}:liveflow:profile:display-name:{userId}`，TTL `10m ± 60s`。
   - *备选*：放到 `room-cache` 或 JVM 本地缓存。未选本地缓存是因为多实例下改昵称难以跨实例即时同步；未选 `room-cache` 是因为 `room-cache` 默认关闭（旁路模式），而显示名缓存应对所有部署默认生效。
   - *连接池*：将 Hikari `maximum-pool-size` 默认值从 10 提高到 25（可由 `LIVEFLOW_MYSQL_POOL_MAX_SIZE` 覆盖），避免 60 并发下混合读写排队超时。

2. **历史阻断表采用实例本地 `volatile` 不可变快照（O2）**
   - *选择*：在 `RoomProcessingBlocks` 内缓存 `history` 组 + `accepted` 主题的阻断集，默认 TTL `1500ms`（`liveflow.room-messages.v2.block-cache-millis`，`0` 关闭），本机 `record()` 写入时立即置空失效。
   - *理由*：阻断表仅在极端位点越界时写入，1.5s 的跨实例感知延迟完全可接受，且实现极简、零额外 Redis 依赖。

3. **删除发送入口前置 `findQueued`，完全依赖 `claim-message.lua` 原子裁决（O3）**
   - *选择*：删除 `RoomMessageService.submit()` 入口处的 `admission.findQueued(...)`，保留 `catch` 降级块中的 `findQueued` 以及 `claim()` 返回 `ACCEPTED` 时的幂等返回分支。
   - *理由*：`claim-message.lua` 已原子处理 `ACCEPTED`/`CONFLICT`/`PENDING`/`RATE`/`NEW`，配合 O1 与 `room-cache` 后查房与查昵称均为亚毫秒级，省掉 99.9% 正常请求的 1 次串行 Redis RTT 且无需修改 Lua 脚本。

4. **复用 `RoomCacheRedis` 独立连接实现 `RoomDetailsRepository`（O4）**
   - *选择*：将 `RoomCacheRedis` 提升为共享基础设施组件，供 `RoomExistenceRepository` 与新增 `RoomDetailsRepository` 共用；详情 Key 为 `{env}:liveflow:room:details:{roomId}`，正缓存存 JSON（TTL 4–6m），负缓存存 `"__NONE__"`（TTL 4–6s），同机并发通过 `ConcurrentHashMap<String, CompletableFuture>` 合并并经 `RoomSourceBudget` 控制回源。
   - *一致性*：创建房间提交后预热详情缓存；房主在 `UserProfileService.save()` 改昵称后尽力失效本人房间详情缓存。

5. **WS 定时会话复查改为 `AuthSessionStore.checkCurrentBatch` + Redis Pipeline（O5）**
   - *选择*：在 `AuthSessionStore` 提供 `default` 批量方法，`AuthSessionRepository` 用 `executePipelined` 一次往返批量 `HGET sessionId`；`RoomSocketHandler.maintain()` 收集本轮到期连接，按每批最多 100 条交由单条虚拟线程执行批量复查。
   - *理由*：不引入额外协议或定时任务，在 900 连接下将 Redis 复查 RTT 从 ~60 次/秒压减至 ~1 次/秒。

## Risks / Trade-offs

- **[Risk] 房主改昵称后缓存刷新/失效失败导致短时间展示旧昵称** → Mitigation：记录 warn 日志，显示名缓存 10m TTL、房间详情缓存 4–6m TTL 自动兜底收敛。
- **[Risk] 集成测试直接插 SQL 写入 `room_message_processing_blocks` 后立即断言 `GET /messages` 返回 503，受 1.5s 缓存影响** → Mitigation：提供 `liveflow.room-messages.v2.block-cache-millis=0` 开关，测试配置或相关用例显式设为 `0` 或按需刷新。
- **[Risk] `RoomCacheRedis` 共享给 `RoomDetailsRepository` 后需妥善管理关闭生命周期** → Mitigation：将其注册为独立 Spring Bean（实现 `DisposableBean` / `@PreDestroy`），统一管理 Lettuce Client 与连接释放。

## Migration Plan

- 纯代码与配置向后兼容发布，无数据库表结构迁移（无需新增 Flyway SQL）。
- 新增配置项均带默认安全值，滚动升级三实例无停机风险；如遇异常可通过环境变量关闭阻断缓存（`=0`）或切回房间缓存旁路模式（`LIVEFLOW_ROOM_CACHE_ENABLED=false`）。
