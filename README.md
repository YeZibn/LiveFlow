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
