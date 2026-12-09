## Why

LiveFlow 重建版需要先建立可构建、可启动的后端骨架。统一 MVC 接入和模块依赖方向，便于后续按同一结构实现认证、房间和弹幕。

## What Changes

- 在 `backend/` 建立 Java 21 Maven 父工程、Maven Wrapper 和 `liveflow-api`、`liveflow-core`、`liveflow-infrastructure` 三个子模块。
- 从 `liveflow-api` 组装 Spring MVC 应用并产出可执行 JAR。其余两个模块产出普通 JAR。
- 提供 `GET /actuator/health`，用于验证骨架能独立启动并响应 HTTP 请求。

## Capabilities

### New Capabilities

- `backend-bootstrap` — 统一构建后端三个模块，并启动提供健康接口的 API 应用。

### Modified Capabilities

无。

## Impact

新增 `backend/` 下的构建文件、API 启动入口和最小配置，并补充 README 的构建与启动说明。房间详情、认证、弹幕和中间件接入属于后续变更。
