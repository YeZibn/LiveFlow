# LiveFlow

LiveFlow 是一个支持多实例部署的直播弹幕系统。观众进入房间后通过 WebSocket 接收实时弹幕，主动上翻时读取已落库的历史。

重建版采用 Spring MVC 和 Maven 三模块结构。模块边界、代码归属与首批构建验收见 [后端架构设计](docs/design/architecture.md)。

## 本地启动

使用 JDK 21。Maven Wrapper 会在首次运行时下载所需的 Maven 版本。当前骨架可独立启动。

```bash
cd backend
./mvnw clean verify
java -jar liveflow-api/target/liveflow-api-0.1.0-SNAPSHOT.jar --server.address=127.0.0.1
```

启动完成后，在另一个终端调用健康接口。预期返回 HTTP `200`，其中 `status` 为 `UP`。

```bash
curl --fail http://127.0.0.1:8080/actuator/health
```

## Redis 本地联调

在项目根目录启动 Redis，数据保存在 Docker 命名卷中。

```bash
docker compose up -d --wait
docker compose exec redis redis-cli ping
```

默认宿主机端口为 16379，可通过 `LIVEFLOW_REDIS_PORT` 修改。应用在 `backend/` 目录启用 Redis 配置。

```bash
java -jar liveflow-api/target/liveflow-api-0.1.0-SNAPSHOT.jar \
  --server.address=127.0.0.1 --spring.profiles.active=redis
```

在 Redis 运行时执行应用读写测试。

```bash
LIVEFLOW_REDIS_INTEGRATION=true ./mvnw clean verify
```

使用 `docker compose down` 停止容器，命名卷中的数据会保留。

## 账号持久化联调

使用一套独立的 MySQL 8.4 测试库，将 `LIVEFLOW_MYSQL_URL`、`LIVEFLOW_MYSQL_USERNAME` 和 `LIVEFLOW_MYSQL_PASSWORD` 配置为该库的连接信息。库应已创建，首次启动由 Flyway 建立账号表。

在 `backend/` 下启用 MySQL profile 启动 API。

```bash
java -jar liveflow-api/target/liveflow-api-0.1.0-SNAPSHOT.jar \
  --server.address=127.0.0.1 --spring.profiles.active=mysql
```

在同样的环境变量下运行账号集成测试。

```bash
LIVEFLOW_MYSQL_INTEGRATION=true ./mvnw clean verify
```

测试会向目标库写入测试账号。账号规则见 [认证模块设计](docs/design/auth/design.md)。
