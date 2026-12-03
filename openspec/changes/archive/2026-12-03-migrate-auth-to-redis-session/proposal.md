## Why

LiveFlow 的受保护请求已经依赖 Redis 判断账号的当前会话。改用 Session Cookie 可以保留换设备后的即时撤销，同时简化 JWT 签发、凭证轮换和前端恢复登录的流程。

## What Changes

- **BREAKING** 受保护 HTTP 接口改用 Session Cookie 和页面会话标识。登录与 `/me` 返回会话摘要，移除 `/refresh` 和 Bearer 鉴权。
- 保留 Redis 单会话裁决、认证态 CSRF 和定向退出。拒绝旧标签页携带新会话 Cookie 发起的旧操作。
- 房间 Ticket、WebSocket 兑票及长连接会话复查继续绑定已认证会话。
- 协调切换前后端，用户重新登录一次。切换和回滚均要求旧凭证无法恢复认证。

## Capabilities

### New Capabilities

### Modified Capabilities

- `user-auth`：Session Cookie、单会话和期限、页面操作绑定、定向退出与恢复登录。
- `user-profile`：本人资料接口的 Session 鉴权和旧页面写入拒绝。
- `room-creation`：创建房间的 Session 鉴权和旧页面写入拒绝。
- `room-discovery`：目录请求使用已确认的当前 Session。
- `room-messages`：票据、发送、回执和历史接口的 Session 鉴权。

## Impact

涉及认证服务与 Redis 仓储、HTTP 安全与 CSRF 过滤器、业务控制器的身份来源、Vue 认证和 API 请求封装。账号与房间业务表无需迁移。发布与回滚需要隔离凭证和会话键空间。 [迁移方案](../../../../docs/design/auth/redis-session-migration.md)
