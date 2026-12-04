## 1. O1：发送者显示名 Redis 缓存与 Hikari 连接池调优

- [x] 1.1 在 `liveflow-core` 新增 `UserDisplayNameCache` 端口接口，并在 `liveflow-infrastructure` 实现 `RedisUserDisplayNameCache`（支持可配置 TTL 与 ±60s 随机抖动、异常容错）
- [x] 1.2 在 `UserProfileService` 新增 `readDisplayName(long userId)`（缓存优先、异常降级直查 MySQL、未命中回填）并在 `save()` 提交成功后同步刷新/失效缓存
- [x] 1.3 更新 `RoomMessageService.submit()` 使用 `profiles.readDisplayName(scope.userId())`，并在 `application.yaml` 显式配置 Hikari `maximum-pool-size`（默认 25）与 `minimum-idle`（默认 5）

## 2. O2：历史阻断表本地短缓存

- [x] 2.1 在 `RoomProcessingBlocks` 新增 `volatile` 不可变阻断快照及可配置 TTL（`liveflow.room-messages.v2.block-cache-millis`，默认 `1500`，`0` 为关闭）
- [x] 2.2 在 `RoomProcessingBlocks.record()` 写入新阻断时立即失效本机缓存快照，并核对/适配直接插库测试（如 `AuthIntegrationTest`）

## 3. O3：移除弹幕发送前置 `findQueued` 冗余 RTT

- [x] 3.1 删除 `RoomMessageService.submit()` 入口处的前置 `admission.findQueued(...)` 调用，保留 `catch` 异常兜底分支与 `claim()` 返回 `ACCEPTED` 时的幂等返回逻辑

## 4. O4：房间详情接入共享 `room-cache`

- [x] 4.1 将 `RoomCacheRedis` 抽离为共享基础设施组件，支持房间详情正/负缓存读写与删除，统一管理 Lettuce 连接生命周期
- [x] 4.2 在 `liveflow-core` 新增 `RoomDetailsStore` 端口，并在 `liveflow-infrastructure` 实现 `RoomDetailsRepository`（复用 `RoomCacheRedis` 与 `RoomSourceBudget`，提供同机 singleflight 并发合并与异常降级直查 MySQL）
- [x] 4.3 更新 `RoomService.readDetails()` 走 `RoomDetailsStore`，在 `RoomService.create()` 提交后预热详情缓存，并在 `UserProfileService.save()` 提交后尽力失效房主所属房间详情缓存

## 5. O5：WS 定时 Session 复查改为 Redis Pipeline 批处理

- [x] 5.1 在 `AuthSessionStore` 新增 `SessionState` 与 `checkCurrentBatch` 批量复查接口（提供默认实现），并在 `AuthSessionRepository` 使用 `executePipelined` 批量 `HGET sessionId` 实现
- [x] 5.2 更新 `RoomSocketHandler.maintain()` 收集本轮到期连接，按每批最多 100 条通过虚拟线程调用批量复查，保持与单条复查完全等价的关闭/刷新语义

## 6. 测试验证与三实例对比压测

- [x] 6.1 补充并运行 O1–O5 对应单元测试，执行 `./mvnw clean verify` 及 `LIVEFLOW_AUTH_INTEGRATION=true` 端到端集成测试确保 0 回归
- [x] 6.2 在相同本地三实例环境（开启 `room-cache`）复测写 QPS、房间读 QPS、历史读 QPS 与 900 连接高扇出交付，在 `docs/benchmarks/` 输出优化前后对比报告
