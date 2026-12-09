## 1. Maven 工程骨架

- [x] 1.1 在 `backend/` 新建 Java 21 父 POM，固定 Spring Boot 与 Maven Wrapper 版本，声明三个子模块。
- [x] 1.2 新增三个子模块的 POM，设置单向依赖，并将 Spring Boot 重打包限定在 `liveflow-api`。

## 2. MVC 应用入口

- [x] 2.1 在 API 模块加入 Spring MVC 与 Actuator 依赖，创建 `com.liveflow.LiveFlowApplication`，配置健康端点。
- [x] 2.2 在 README 记录构建命令、API JAR 启动命令和本地健康检查地址。

## 3. 验收

- [x] 3.1 在 `backend/` 运行 `./mvnw clean verify`，确认三个模块通过构建，且只有 API JAR 具有 Spring Boot 可执行布局。
- [x] 3.2 在无需连接 MySQL、Redis 和 Kafka 的环境启动 API JAR，验证 `GET /actuator/health` 返回 HTTP `200` 和 `status: UP`。
