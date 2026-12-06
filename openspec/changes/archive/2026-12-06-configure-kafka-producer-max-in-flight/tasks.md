## 1. 配置与生产者改造

- [x] 1.1 在 `RoomKafkaSettings` 中新增 `maxInFlight` 字段（绑定 `@Value("${liveflow.room-messages.v2.max-in-flight:1024}")`），并在构造函数中校验 `maxInFlight >= 1`（非法值抛出 `IllegalArgumentException`）
- [x] 1.2 在 `RoomKafkaProducer` 中将硬编码的 `new Semaphore(256)` 替换为 `new Semaphore(settings.maxInFlight)`，并同步更新类/方法注释
- [x] 1.3 在 `backend/liveflow-api/src/main/resources/application.yaml` 的 `liveflow.room-messages.v2` 下补充 `max-in-flight: ${LIVEFLOW_ROOM_MESSAGES_MAX_IN_FLIGHT:1024}`

## 2. 测试与文档同步

- [x] 2.1 更新 `RoomKafkaRuntimeTest` 中 `RoomKafkaSettings` 构造调用及默认 `1024` 并发上限断言，新增自定义 `maxInFlight` 生效与非正数配置抛异常的单元测试
- [x] 2.2 运行后端单元测试验证通过（`./mvnw -pl liveflow-infrastructure,liveflow-api test -Dtest=RoomKafkaRuntimeTest`）
- [x] 2.3 同步更新 `docs/design/room-messages/v2/deployment-and-operations.md` 中“入口在途生产上限”和环境变量表的实现状态标注
