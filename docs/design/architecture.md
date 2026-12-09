# LiveFlow 后端架构设计

**状态**　MVC 三模块骨架已实现。在 JDK 21 下完成三模块构建，并通过启动 API JAR 和请求健康接口验证。

## 交付范围

LiveFlow 重建版的第一版覆盖多实例登录与会话保护、弹幕幂等与定序、Kafka 异步投递与双消费组、Redis 跨实例广播、单连接背压和房间微批。观众进房、刷新和重连只建立实时接收，主动上翻时才从 MySQL 查历史。

工程骨架已覆盖三个模块的构建、应用启动和健康接口。认证从[账号模型与密码规则](auth/design.md)开始，接下来逐步接入注册和登录。房间详情查询用于验证房间业务的分层。

## 模块与依赖

```text
liveflow-api ───────────────────→ liveflow-core
      └──→ liveflow-infrastructure ──→ liveflow-core
```

| 模块 | 职责 | 典型代码 |
| --- | --- | --- |
| `liveflow-api` | 组装并运行应用。接收 HTTP 和 WebSocket 请求，校验传输层输入，转换响应和错误。维护本机 WebSocket 连接与房间订阅生命周期。 | `RoomController`、请求与响应 DTO、Spring Security 配置、`RoomSocketHandler`、`LocalRoom`、`RoomConnection` |
| `liveflow-core` | 表达业务对象、规则和用例。由用例定义所需的存储与消息接口。 | `LoginSession`、`DanmakuSubmission`、`GetRoomDetails`、`SubmitDanmaku`、`RoomRepository`、`SubmissionStore` |
| `liveflow-infrastructure` | 对接 MySQL、Redis、Kafka。实现核心用例的接口，接收 Kafka 批次，处理消费确认。 | MyBatis Mapper、Flyway 迁移、Redis Lua、Redis Pub/Sub 适配、Kafka Producer、广播与历史监听器 |

HTTP 通过 Spring MVC Controller 进入核心用例。API 对基础设施的依赖用于应用装配。业务 Controller 使用核心用例的公开方法。核心用例使用 `core` 定义的接口，具体实现由应用启动时装配。

当前房间接口提供创建和按 UUID 查询。创建时复用写请求会话与 CSRF 校验，以服务端会话中的账号作为房主；房间路径的 GET、HEAD 也要求有效会话，但不校验 CSRF。其他安全方法仍按各自接口的授权需求配置。两个房间接口在 `mysql` 与 `redis` profile 同时启用时装配。

在各模块内优先按认证、房间、弹幕组织包。包内对象可以直接组合，公开接口用于稳定的跨包调用，以及存储、消息等外部依赖的接入。 [Spring Boot 代码组织](https://docs.spring.io/spring-boot/reference/using/structuring-your-code.html)

## 对象与状态归属

| 状态 | 所有者 | 状态变化 |
| --- | --- | --- |
| 当前登录会话及 CSRF 绑定 | 核心的登录用例和会话模型，Redis 保存共享状态 | 登录用例发起会话替换，Redis 实现原子更新。HTTP 鉴权和 WebSocket 会话复查使用同一会话存储。 |
| 弹幕提交预约及确认结果 | `DanmakuSubmission` 表达提交语义，`SubmissionStore` 保存共享状态 | `SubmitDanmaku` 编排预约、发号、投递与确认。Redis 实现核对预约归属后更新或回滚。 |
| 本机房间成员、订阅与待刷批次 | `LocalRoom` | 从首位加入、订阅确认、弹幕到达、批次到期和末位离开等事件推进。房间将批次序列化后交给各连接。 |
| 单连接的就绪、心跳和待发队列 | `RoomConnection` | 房间调用 `offer(frame)`。连接在自己的锁下处理队列和状态，由单个虚拟线程串行写出。 |
| 历史记录与消费进度 | MySQL 存储历史，Kafka 存储消费位点 | 历史用例通过存储接口完成幂等批量事务。事务成功返回后，监听器确认 Kafka 位点。 |

## 典型调用路径

### 查询房间详情

1. HTTP 请求通过认证，Controller 解析房间标识并调用 `GetRoomDetails`。
2. 用例通过 `RoomRepository` 查询房间。MyBatis 实现负责访问 MySQL，并将数据库记录还原为业务对象。
3. 房间存在时返回详情。房间不存在时由 API 映射为 `404`。非法标识由 API 返回 `400`。存储不可用按依赖故障处理。

### 发送、广播与历史

1. `SubmitDanmaku` 通过 Redis 完成账号幂等预约与冷却，再按房间分配递增序号。Kafka Broker 确认后，HTTP 返回 `202`。确认结果未知时，客户端查询原提交的回执。
2. 广播消费组通过 Redis Pipeline 发布房间弹幕。各实例的 Redis 订阅适配器把消息交给本机 `LocalRoom`。房间合批并共享序列化结果，连接按自己的背压规则写出。
3. 历史消费组独立写 MySQL。数据库事务失败时保留待处理位点，重放时按正式消息标识和房间序号识别已有记录。用户主动上翻时按房间序号游标查询已提交的历史页。

`202`、实时收到、历史可查分别对应 Kafka 受理、WebSocket 交付和 MySQL 事务提交三个时点。

## 构建与验收

```text
backend/
├── pom.xml
├── mvnw
├── mvnw.cmd
├── .mvn/
├── liveflow-api/
│   ├── pom.xml
│   └── src/main/java/com/liveflow/LiveFlowApplication.java
├── liveflow-core/
│   └── pom.xml
└── liveflow-infrastructure/
    └── pom.xml
```

父 POM 管理 Java 21 和依赖版本，Maven Wrapper 固定构建工具。只有 `liveflow-api` 打包为可执行 Spring Boot JAR，其余模块打包为普通 JAR。启动类位于 `com.liveflow` 根包。第一版三实例部署使用同一份可执行产物，共享 MySQL、Redis 和 Kafka。 [Maven 多模块构建](https://maven.apache.org/guides/mini/guide-multiple-modules.html) · [Spring Boot 组件扫描](https://docs.spring.io/spring-boot/reference/using/structuring-your-code.html)

| 阶段 | 验收条件 |
| --- | --- |
| 工程骨架 | 在 `backend/` 下运行 `./mvnw clean verify`，三个模块构建成功。启动 API 的可执行 JAR 时无需预先运行中间件，`GET /actuator/health` 返回 HTTP `200` 和 `UP`。 |
| 房间详情分层验收 | 接入 MySQL 后查询存在的房间返回详情，查询不存在的房间返回 `404`。从 Controller 能沿核心用例和存储接口定位到 MyBatis 实现。 |
| 第一版集成 | 三实例验证会话替换、提交去重、消费重放、跨实例扇出、慢连接背压、合帧，以及刷新和重连零历史请求。 |

启动命令和默认端口见 [README](../../README.md)。Spring Boot 版本见[父 POM](../../backend/pom.xml)，Maven 版本见 [Wrapper 配置](../../backend/.mvn/wrapper/maven-wrapper.properties)。 [Spring Boot 健康端点](https://docs.spring.io/spring-boot/reference/actuator/endpoints.html)
