# backend-bootstrap Specification

## Purpose

为 LiveFlow 后端提供统一的构建与启动基线，让开发者从源码生成一致的模块产物，并通过健康接口确认服务已启动后再接入业务和外部依赖。

## Requirements

### Requirement: 后端模块统一构建

后端 MUST 提供一个构建入口，能够生成 API、核心和基础设施三个模块的产物。API 产物 MUST 能作为独立可执行 JAR 启动。

#### Scenario: 从源码构建全部后端模块

- **WHEN** 开发者在具备 JDK 21 和依赖下载条件的环境中执行后端统一构建
- **THEN** 构建成功，生成三个模块的 JAR，其中 API JAR 可以直接启动

### Requirement: 骨架独立启动及健康检查

骨架应用 MUST 能在 MySQL、Redis 和 Kafka 均未运行时启动。启动完成后，`GET /actuator/health` MUST 返回 HTTP `200` 和 JSON 状态 `UP`。

#### Scenario: 未启动中间件时检查应用健康

- **WHEN** 开发者在 MySQL、Redis 和 Kafka 均未运行的环境中启动 API JAR，并在启动完成后请求健康接口
- **THEN** 接口返回 HTTP `200`，响应体的 `status` 字段为 `UP`
