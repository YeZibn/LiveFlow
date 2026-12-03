## Why

LiveFlow 已从 Redis 读取当前会话来验证写请求，可以在同一份会话记录中保存该会话的 CSRF 令牌。同步器令牌模式把签发、校验和失效统一到会话生命周期，简化当前的双提交 Cookie 与 HMAC 签名配置。

## What Changes

- **BREAKING** `GET /api/v1/auth/csrf` 的两个用途改为返回不可缓存的 `200` JSON。Vue 将令牌留在当前标签页内存，通过 `X-CSRF-TOKEN` 提交。
- 为匿名预会话和认证会话各自保存服务端令牌。匿名预会话固定 15 分钟，新建按可信来源限流，复用已有记录时返回原令牌。认证态获取接口只读复用当前会话的令牌。
- 沿用 Redis 账号级会话裁决、`X-Session-Id`、来源检查、定向退出和房间 Ticket 协议。前后端协调切换并验证回滚。

## Capabilities

### New Capabilities

### Modified Capabilities

- `user-auth`：匿名和认证态 CSRF 交付、令牌生命周期、字段校验、跨页恢复和发布切换。

## Impact

影响认证服务、Redis 会话仓储、HTTP 过滤链、Vue 认证和 API 请求封装，以及认证与各业务接口中对 CSRF 的说明。业务规范继续引用统一的认证规则。 [已确认方案](../../../../docs/design/auth/csrf-synchronizer-token.md)

本变更以 `migrate-auth-to-redis-session` 的规格为基线。该迁移已实施，两个变更应按 Redis Session 迁移、同步器令牌的顺序同步主规格和归档。 [Redis Session 迁移方案](../../../../docs/design/auth/redis-session-migration.md)
