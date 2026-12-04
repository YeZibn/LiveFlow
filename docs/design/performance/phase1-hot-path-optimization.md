# LiveFlow 第一阶段热路径性能优化设计

- **文档状态**：已确认（待实现）
- **基线证据**：[三实例基准压测与性能瓶颈分析报告](../../benchmarks/three-instance-2026-12-04/report.md)
- **关联设计**：[直播间弹幕 V2 设计](../room-messages/v2/design.md) · [直播间与存在性缓存设计](../room/design.md) · [个人主页 V1 设计](../profile/design.md) · [账号认证与会话设计](../auth/design.md)

---

## 1. 背景、目标与范围

### 1.1 背景与实测基线
在 2026-12-04 的本地三实例（各 `-Xmx512m`，6 分区 Kafka，开启 `room-cache`）基准压测中，系统验证了 900 并发 WebSocket 连接、21.6 万次消息 100% 零重复交付与 0 落库丢失，但同时也暴露出 5 处明确的代码级热路径瓶颈：
- 6 房间 60 并发弹幕写入仅 **140.1 QPS**（P50 328.5 ms），伴随 6 次 `503`；
- 60 并发历史分页读仅 **91.9 QPS**（P50 495.4 ms），伴随 12 次 `503`；
- 60 并发房间详情读为 **463.9 QPS**（P50 84.8 ms），尚未真正命中 `room-cache`；
- 900 在线 WS 连接每 15 秒逐连接单独向 Redis 发起 `HGET` 复查会话，产生高频零散 RTT。

### 1.2 优化目标与非目标
- **本阶段目标（第一阶段，纯后端透明优化）**：
  1. 彻底解除弹幕写入热路径对 MySQL 的同步依赖，消除 HikariCP 连接池排队与偶发 `503`；
  2. 减少弹幕发送、历史分页读、房间详情读与 WS 会话复查的冗余 DB/Redis 往返次数；
  3. **零对外协议变更**：不修改任何 HTTP/WebSocket 请求响应结构、错误码语义、前端代码及既有 OpenSpec 契约；
  4. 优化完成后在相同三实例环境下复测，产出优化前后对比报告。
- **本阶段非目标（归入后续阶段）**：
  - WebSocket 热点房间时间窗口聚合数组帧（涉及 WS 帧协议与前端解码变更，列为第二阶段按需评估）；
  - 中间件物理拆分与多 Broker Kafka 集群部署。

### 1.3 验收目标（同环境三实例对比）
在与 [基线压测报告](../../benchmarks/three-instance-2026-12-04/report.md) 相同的本地三实例（`18081/18082/18083`，单实例 `-Xmx512m`，6 分区 Kafka，开启 `room-cache`）配置下：
- 6 房间 60 并发弹幕写入：QPS 显著高于基线 140.1（目标 **≥ 350 QPS**），0 失败、0 落库丢失；
- 60 并发房间详情读：QPS 显著高于基线 463.9（目标 **≥ 1,500 QPS**），0 失败；
- 60 并发历史分页读：0 失败（消除基线 12 次 `503`），QPS 与 P50 延迟明显改善；
- 900 并发 WS 连接 15 条/秒持续交付：保持 **100% 送达、0 重复、0 异常断连**，且 Redis 会话复查命令频次下降一个数量级。

---

## 2. 总体改动总览

| 编号 | 优化项 | 所属模块 | 是否改协议 | 核心机制 |
| --- | --- | --- | --- | --- |
| **O1** | 发送者显示名 Redis 缓存 + Hikari 连接池调优 | `core` / `infrastructure` / `api` | 否 | `UserDisplayNameStore` 缓存 `userId -> displayName`；`maximum-pool-size` 默认提至 `25` |
| **O2** | 历史阻断表本地短缓存 | `infrastructure` | 否 | `RoomProcessingBlocks` 内存 `volatile` 快照（默认 TTL `1500ms`），本机写入主动失效 |
| **O3** | 移除弹幕发送前置 `findQueued` 冗余 RTT | `core` | 否 | 复用 `claim-message.lua` 内置的 `ACCEPTED`/`CONFLICT`/`PENDING` 裁决，保留异常兜底 |
| **O4** | `GET /rooms/{roomId}` 房间详情接入 `room-cache` | `core` / `infrastructure` | 否 | 复用独立 `RoomCacheRedis` 与 `RoomSourceBudget` 缓存详情 JSON，支持创建预热与资料变更失效 |
| **O5** | WS 定时 Session 复查改为 Redis Pipeline 批处理 | `core` / `infrastructure` / `api` | 否 | `AuthSessionStore.checkCurrentBatch` 按批（≤ 100）通过 Pipeline 一次往返批量校验 |

---

## 3. 详细模块设计

### 3.1 O1：发送者显示名 Redis 缓存与 Hikari 连接池调优

#### 现状与问题
- [RoomMessageService.java](../../../backend/liveflow-core/src/main/java/com/liveflow/core/room/message/RoomMessageService.java#L152) 每次 `submit()` 均调用 `profiles.read(scope.userId()).displayName()`，同步查询 MySQL `users LEFT JOIN user_profiles`。
- [application.yaml](../../../backend/liveflow-api/src/main/resources/application.yaml#L22-L24) 未配置 Hikari `maximum-pool-size`，沿用默认值 `10`，60 并发写与历史读写共享 10 条连接引发排队超时。

#### 目标设计
1. **端口与职责归属**：
   - 在 `liveflow-core` 新增 `UserDisplayNameCache` 接口（归属 `com.liveflow.core.profile.service`）：
     ```java
     public interface UserDisplayNameCache {
         Optional<String> find(long userId);
         void put(long userId, String displayName);
         void evict(long userId);
     }
     ```
   - 在 `liveflow-infrastructure` 新增 `RedisUserDisplayNameCache` 实现，使用业务 `StringRedisTemplate`。
2. **Redis Key 与 TTL 策略**：
   - Key 格式：`{environment}:liveflow:profile:display-name:{userId}`（与 `RedisMessageState` 共享环境前缀隔离）。
   - Value：UTF-8 纯文本 `displayName`（已规范化的非空昵称或登录用户名）。
   - TTL：基础 `10m` 叠加 `±60s` 随机抖动（9–11 分钟），避免集中失效。
3. **读写与一致性边界**：
   - **读取路径**：`UserProfileService` 新增 `public String readDisplayName(long userId)`：
     1. 先读 `displayNameCache.find(userId)`；命中直接返回（0 MySQL 查询）；
     2. 缓存异常（`DataAccessException` 等）记 debug 日志并**透明降级直查 MySQL**，不阻塞弹幕发送；
     3. 未命中时调用 `read(userId).displayName()` 查库，成功后尽力 `displayNameCache.put(userId, displayName)`（回填失败不影响返回）。
   - **写入/失效路径**：`UserProfileService.save(userId, ...)` 在 MySQL 事务提交成功后，调用 `displayNameCache.put(userId, saved.displayName())`（若写入异常则尽力 `evict`，再失败仅记 warn 日志，由 TTL 兜底最终一致）。
   - **账号不存在语义**：账号不存在时 `read(userId)` 仍抛出 `AuthFailure(AUTH_SESSION_INACTIVE)`，且不写入负缓存（由会话鉴权前置拦截）。
4. **连接池配置**：
   - [application.yaml](../../../backend/liveflow-api/src/main/resources/application.yaml) 中 `spring.datasource.hikari` 新增：
     ```yaml
     maximum-pool-size: ${LIVEFLOW_MYSQL_POOL_MAX_SIZE:25}
     minimum-idle: ${LIVEFLOW_MYSQL_POOL_MIN_IDLE:5}
     ```

---

### 3.2 O2：历史阻断表本地短缓存

#### 现状与问题
- [RoomHistoryService.java](../../../backend/liveflow-core/src/main/java/com/liveflow/core/room/message/RoomHistoryService.java#L134) 每次 `GET /messages` 在只读事务内调用 `protection.blockedRooms(List.of(roomId))`，直接触发 [RoomProcessingBlocks.java](../../../backend/liveflow-infrastructure/src/main/java/com/liveflow/infrastructure/message/RoomProcessingBlocks.java#L58-L80) 查询 MySQL `room_message_processing_blocks`。

#### 目标设计
1. **缓存结构**：
   - 在 `RoomProcessingBlocks` 内部维护不可变快照 `record BlockSnapshot(Set<String> blockedRooms, Set<Integer> blockedPartitions, long expiresAtNanos)`，使用 `private volatile BlockSnapshot historyBlocks`。
   - 仅缓存 `history` 消费组 + `accepted` 主题的阻断集（与 `blockedRooms()` 查询条件一致）。
   - 缓存 TTL 通过 `${liveflow.room-messages.v2.block-cache-millis:1500}` 配置；设为 `0` 时退化为每次直查 MySQL（便于集成测试验证即时生效）。
2. **并发与失效语义**：
   - 读命中未过期快照时直接在内存匹配 `roomIds` 返回（0 DB 查询）。
   - 快照缺失或过期时加局部同步块（或允许少量并发回源后覆盖 `volatile` 引用）查询 MySQL 并刷新快照。
   - 本机调用 `record(...)` 写入新阻断后，立即置 `historyBlocks = null`，本机 0 延迟感知；其他实例最长在 `1.5s` 内感知。
   - **降级与容错**：刷新查询发生 DB 异常时直接向上抛出，不复用已过期快照，保持故障可见性。
3. **测试兼容性**：
   - 若现有集成测试（如 `AuthIntegrationTest`）直接向 MySQL 插入 `room_message_processing_blocks` 行并立即断言 `GET /messages` 返回 503，需在测试配置中将 `liveflow.room-messages.v2.block-cache-millis=0` 或在测试内等待/刷新，确保测试语义不被缓存干扰。

---

### 3.3 O3：移除弹幕发送热路径前置 `findQueued` 冗余 RTT

#### 现状与问题
- [RoomMessageService.java](../../../backend/liveflow-core/src/main/java/com/liveflow/core/room/message/RoomMessageService.java#L143) 在 `submit()` 开头先调 `admission.findQueued(...)` 查 Redis，随后第 168 行再调 `admission.claim(...)` 执行 `claim-message.lua`。
- 核对 [RedisMessageState.java](../../../backend/liveflow-infrastructure/src/main/java/com/liveflow/infrastructure/message/RedisMessageState.java#L104-L137) 可知，`claim-message.lua` 已经原子检查了 `submitKey` 的 `ACCEPTED`、`CONFLICT`、`PENDING` 状态，只有在非重复提交时才校验冷却并创建 `NEW` 预约。

#### 目标设计
1. **热路径收敛**：
   - 删除 `RoomMessageService.submit()` 入口处的无条件 `admission.findQueued(...)` 调用。
   - `rooms.exists()`（走 `room-cache`）与 `profiles.readDisplayName()`（走 O1 缓存）均在亚毫秒内完成，直接进入 `producer.acquireSlot()` → `admission.claim(...)`。
   - 当 `claim(...)` 返回 `reservation.alreadyAccepted()`（即 Lua 命中 `ACCEPTED`）时，保持原有逻辑：归还 `slot` 与 `permit`，直接返回已完成 `CompletableFuture`。
2. **降级路径保留**：
   - 保留 `catch (RoomExistenceStore.Unavailable | DataAccessException | TransactionException)` 块内的 `admission.findQueued(...)` 兜底，确保查房/查资料异常时重复提交仍能幂等读回已确认结果。
3. **行为等价性验证**：
   - 重复提交相同 `clientMessageId` + 相同正文：仍返回原 `accepted`（不消耗冷却）；
   - 重复提交相同 `clientMessageId` + 不同正文：仍由 `claim-message.lua` 返回 `CONFLICT` → `409 MESSAGE_ID_CONFLICT`；
   - 重复提交在途 `PENDING` 请求：仍由 `claim-message.lua` 返回 `PENDING` → `503 MESSAGE_SUBMISSION_UNKNOWN`（附回执地址）；
   - 正常首次发送：减少 1 次串行 Redis RTT。

---

### 3.4 O4：`GET /rooms/{roomId}` 房间详情接入 `room-cache`

#### 现状与问题
- [RoomService.java](../../../backend/liveflow-core/src/main/java/com/liveflow/core/room/service/RoomService.java#L70-L72) 的 `readDetails(String roomId)` 直接调用 `rooms.findDetails(roomId)` 查询 MySQL，完全绕过了独立 `room-cache` Redis。

#### 目标设计
1. **缓存端口与存储复用的边界**：
   - 在 `liveflow-core` 新增 `RoomDetailsCache` 接口（或扩展 `RoomExistenceStore` 同层抽象，推荐独立小接口 `RoomDetailsStore` 保持职责单一）：
     ```java
     public interface RoomDetailsStore {
         Optional<RoomMapper.DetailsRow> find(String roomId);
         void warm(RoomMapper.DetailsRow details);
         void evict(String roomId);
     }
     ```
   - `liveflow-infrastructure` 新增 `RoomDetailsRepository` 实现：
     - **复用** `RoomCacheSettings` 与独立的 `room-cache` Redis 连接（从 `RoomExistenceRepository` 中抽离共享的 `RoomCacheRedis` Bean，避免建立重复 Lettuce 连接池）；
     - 旁路模式（`liveflow.rooms.cache.enabled=false`）时直查 `RoomMapper.findDetails(roomId)`，保持默认行为完全兼容。
2. **Redis Key、值格式与 TTL**：
   - Key 格式：`{environment}:liveflow:room:details:{roomId}`。
   - 正缓存 Value：JSON 序列化的 `DetailsRow`（`roomId`、`title`、`ownerUserId`、`ownerUsername`、`ownerNickname`、`createdAt`），TTL 沿用 `positive-ttl`（4–6 分钟随机）。
   - 负缓存 Value：固定哨兵字符串 `"__NONE__"`，TTL 沿用 `negative-ttl`（4–6 秒随机），防穿透。
3. **防击穿与降级策略**：
   - 同机并发防击穿：使用 `ConcurrentHashMap<String, CompletableFuture<Optional<DetailsRow>>>` 合并同机对同一 `roomId` 的并发回源查询（singleflight）。
   - 复用 `RoomSourceBudget` 限制极端缓存失效时的 MySQL 回源速率；`room-cache` 故障时记录指标并透明降级直查 MySQL。
4. **预热与失效一致性**：
   - **创建预热**：`RoomService.create()` 事务提交成功后，除预热存在性缓存外，同步调用 `roomDetailsStore.warm(...)`。
   - **房主改昵称失效**：`UserProfileService.save()` 提交后，若需即时反映在房间详情页，可通过轻量回调或查询 `RoomMapper.find(userId)` 获取该用户 `roomId`（若有）并调用 `roomDetailsStore.evict(roomId)`；失败仅记日志，由 4–6 分钟 TTL 兜底。

---

### 3.5 O5：WS 定时 Session 复查改为 Redis Pipeline 批处理

#### 现状与问题
- [RoomSocketHandler.java](../../../backend/liveflow-api/src/main/java/com/liveflow/api/room/message/RoomSocketHandler.java#L445-L448) 在每 250 ms 运行一次的 `maintain()` 中，对每条到期（默认 15 s）连接各自起一条虚拟线程单独执行 `sessions.requireCurrent(userId, sessionId)`，即单条 `HGET`。900 在线连接下每 15 秒产生 900 次零散 Redis RTT。

#### 目标设计
1. **批量会话复查契约**：
   - 在 `AuthSessionStore` 新增枚举与批量方法（提供默认逐条实现，保证 Mock/测试零破坏）：
     ```java
     enum SessionState { ACTIVE, INACTIVE, REPLACED }

     default Map<Long, SessionState> checkCurrentBatch(Map<Long, UUID> userSessions) { ... }
     ```
   - `AuthSessionRepository` 覆盖实现 `checkCurrentBatch`：
     - 使用 `redis.executePipelined(...)` 对整批 `userId` 在**一次网络往返**中批量执行 `HGET liveflow:auth:session:v3:{userId} sessionId`；
     - 按返回结果逐一映射为 `ACTIVE`（值相等）、`INACTIVE`（值为 null）、`REPLACED`（值不等）；
     - 管道执行抛出 `DataAccessException` 时统一抛出 `AuthFailure(AUTH_SERVICE_UNAVAILABLE)`。
2. **调度与分批执行**：
   - `RoomSocketHandler.maintain()` 遍历 `connections.values()` 时，收集本轮到期且 `!connection.checking` 的就绪连接，标记 `connection.checking = true`；
   - 将本轮到期连接按每批最多 **100 条**切分，每批启动 1 条虚拟线程调用 `recheckBatch(batch)`：
     - 若同一批次中存在同一 `userId` 的多个连接（例如旧会话与新会话短暂重叠），去重 `userId` 读取当前唯一 `sessionId` 字符串，再逐连接比对各自的 `binding.sessionId()`，语义与单条 `requireCurrent` **100% 一致**；
     - 命中 `INACTIVE` / `REPLACED` 的连接调用 `failAuth(...)` 关闭；命中 `ACTIVE` 的连接更新 `lastCheck` 并释放 `checking = false`；
     - 整批遇到 `AUTH_SERVICE_UNAVAILABLE` 时，按原语义对本批连接调用 `fail(..., "AUTH_SERVICE_UNAVAILABLE", ..., CloseStatus.SERVER_ERROR)`。

---

## 4. 配置变更与兼容性

在 [application.yaml](../../../backend/liveflow-api/src/main/resources/application.yaml) 新增以下向后兼容配置（全部提供安全默认值）：

```yaml
spring:
  datasource:
    hikari:
      connection-timeout: 3000
      maximum-pool-size: ${LIVEFLOW_MYSQL_POOL_MAX_SIZE:25}
      minimum-idle: ${LIVEFLOW_MYSQL_POOL_MIN_IDLE:5}

liveflow:
  room-messages:
    v2:
      block-cache-millis: ${LIVEFLOW_ROOM_MESSAGES_BLOCK_CACHE_MILLIS:1500}
  profile:
    display-name-cache-ttl-seconds: ${LIVEFLOW_PROFILE_DISPLAY_NAME_CACHE_TTL_SECONDS:600}
```

- **向后兼容**：所有 HTTP/WebSocket API 路径、字段、状态码、Cookie、CSRF 规则与前端行为均保持不变。
- **回滚方案**：
  - O1 显示名缓存 / O4 房间详情缓存均内置异常自动降级直查 MySQL；
  - O2 可通过 `LIVEFLOW_ROOM_MESSAGES_BLOCK_CACHE_MILLIS=0` 一键关闭短缓存；
  - O4 随 `LIVEFLOW_ROOM_CACHE_ENABLED=false` 一键切回旁路模式。

---

## 5. 验证与压测对比计划

1. **单元与集成测试**：
   - 新增/补充单元测试：`UserDisplayNameCache` 命中/回源/降级/改名刷新、`RoomProcessingBlocks` 短缓存过期与写入失效、`RoomMessageService` 去前置 `findQueued` 后的重复/冲突/异常兜底语义、`RoomDetailsRepository` 命中/负缓存/并发合并、`AuthSessionRepository.checkCurrentBatch` 管道批查。
   - 运行全量 `./mvnw clean verify` 与 `LIVEFLOW_AUTH_INTEGRATION=true` 端到端集成测试，确保 0 回归。
2. **三实例对比压测**：
   - 使用与 [2026-12-04 基线报告](../../benchmarks/three-instance-2026-12-04/report.md) 完全一致的三实例环境与压测脚本（`bench_qps.mjs` + `bench_three_nodes.mjs`），在 `docs/benchmarks/three-instance-2026-12-04/` 同级新增优化后对比报告，逐项对照 QPS、P50/P99 延迟与错误率提升幅度。
