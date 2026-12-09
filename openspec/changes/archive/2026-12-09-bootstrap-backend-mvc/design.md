## Context

重建分支从空根提交开始。当前设计依据为[后端架构设计](../../../../docs/design/architecture.md)和[变更提案](proposal.md)。

## Goals / Non-Goals

**Goals**

- 建立能够独立构建与启动的 MVC 后端，并固定三模块依赖方向。
- 使用健康接口验收 HTTP 接入和可执行产物。

**Non-Goals**

房间详情、认证、实时弹幕和历史等业务链路另立变更。数据库、Redis 和 Kafka 随相应业务接入。

## Decisions

1. **Maven 父工程统一构建。** `backend/pom.xml` 作为聚合 POM，集中管理 Java 21 和依赖版本。Maven Wrapper 固定 Maven 版本。Spring Boot 重打包只配置在 `liveflow-api`，核心与基础设施保留普通 JAR。
2. **模块依赖单向。** `liveflow-api` 依赖 `liveflow-core` 和 `liveflow-infrastructure`，`liveflow-infrastructure` 依赖 `liveflow-core`。API 装配基础设施，Controller 调用核心用例，外部存储和消息实现放在基础设施。骨架阶段用模块 POM 表达边界，业务类随业务变更落地。
3. **API 采用 Spring MVC，启动类放在根包。** 在 `liveflow-api` 中建立 `com.liveflow.LiveFlowApplication`，统一扫描项目包。健康检查使用 Spring Boot Actuator 的 `health` 端点，直接验证启动后的 HTTP 服务。
4. **按实际接入引入依赖。** 骨架由 MVC 和健康检查相关依赖支撑。为避免启动阶段依赖外部服务，数据库、Redis、Kafka 的客户端与配置在对应业务接入时加入。

## Risks / Trade-offs

- 父工程若向所有子模块继承 Boot 重打包配置，核心和基础设施会失去普通依赖 JAR 的布局。将重打包限定在 API 模块，并在验证时检查三个产物。
- 本次健康响应证明应用和 HTTP 端口可用。中间件配置、鉴权和三实例能力由对应业务变更验收。

## Migration Plan

直接在 `codex/liveflow-rebuild` 新建工程。从源码构建后启动 API JAR，按[骨架规范](specs/backend-bootstrap/spec.md)检查健康响应。这一步无线上切换和数据迁移。
