## Context

`RoomKafkaProducer` 在发送弹幕进入 Redis 预约与定序前，通过本机 `Semaphore` 预占一个在途并发名额，防止异步 MVC（`CompletableFuture`）场景下 Kafka 抖动导致请求无限涌入 `KafkaProducer` 缓冲（默认 32 MB）并白扣用户 10 秒冷却。当前该上限硬编码为 `256`（见 `proposal.md` - Why）。

本变更依据已更新的设计文档 `docs/design/room-messages/v2/deployment-and-operations.md`，将单实例在途生产上限调整为默认 `1024` 并纳入 `RoomKafkaSettings` 统一配置与校验。

## Goals / Non-Goals

**Goals:**

- 通过 `liveflow.room-messages.v2.max-in-flight`（环境变量 `LIVEFLOW_ROOM_MESSAGES_MAX_IN_FLIGHT`）支持按实例规格调整 Producer 在途并发上限，默认值设为 `1024`。
- 在 `RoomKafkaSettings` 构造阶段执行正整数校验（`maxInFlight < 1` 抛出 `IllegalArgumentException`），与既有 Kafka 参数校验保持一致。
- 保持 `RoomKafkaProducer` 既有的非阻塞 `tryAcquire()`、`PublishSlot` 幂等释放及熔断器解耦语义不变。

**Non-Goals:**

- 不改变 Kafka 底层网络参数 `max.in.flight.requests.per.connection`（幂等生产者维持 `<= 5` 的批次包并发约束）或 `buffer.memory` / 超时预算。
- 不调整 `RoomMessagePorts.Producer` 接口签名及 `RoomMessageService` 的预约/回滚编排流程。
- 不支持运行期动态热更新信号量许可数（修改配置后通过实例重启生效）。

## Decisions

1. **配置归属放在 `RoomKafkaSettings`**：
   - 将 `@Value("${liveflow.room-messages.v2.max-in-flight:1024}") int maxInFlight` 加入 `RoomKafkaSettings`，与 `replicas`、`minIsr`、`accepting`、`group-session-millis` 等 V2 运行参数集中校验。
   - 替代方案：直接在 `RoomKafkaProducer` 上注入 `@Value`。放弃原因：分散校验逻辑，不利于单测直接通过 `RoomKafkaSettings` 构造自定义并发上限。
2. **默认值定为 `1024`**：
   - 单条弹幕 JSON 载荷约数百字节，`1024` 条在途消息内存占用在 ~1 MB 量级，可显著提高异步写入突发脉冲的吸收能力；同时相比移除上限，仍可在 Kafka 2.5 秒级卡顿期间把单实例放行上限锚定在可控范围内。
3. **测试策略**：
   - 在 `RoomKafkaRuntimeTest` 中覆盖默认 `1024` 上限、自定义小上限（如验证 `maxInFlight` 配置生效）以及 `maxInFlight <= 0` 的非法参数拒绝测试。

## Risks / Trade-offs

- [Kafka 慢故障期间波及的在途请求数从最多 256 增至最多 1024] → 单实例内存开销仍在 ~1 MB 以内，且可通过环境变量在低配实例或高压环境随时下调 `LIVEFLOW_ROOM_MESSAGES_MAX_IN_FLIGHT`。
- [`RoomKafkaSettings` 构造函数新增参数影响已有测试构造调用] → `RoomKafkaRuntimeTest` 中仅两处直接 `new RoomKafkaSettings(...)`，同步补齐参数即可（也可保留重载或统一更新，推荐直接更新保持单一构造入口）。
