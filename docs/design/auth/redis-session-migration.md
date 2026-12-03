# LiveFlow Redis Session 迁移方案

本文记录从 JWT 切换到 Redis Session 的阶段设计。现行 CSRF 接口见 [同步器令牌方案](csrf-synchronizer-token.md)。

## 决策与范围

**已确认方向**：将 HTTP 鉴权迁移到 Redis Session，由浏览器通过一个 HttpOnly Cookie 携带会话凭证。沿用账号密码、限流、Redis 单会话、会话绑定 CSRF 和房间一次性 Ticket。移除 JWT 签发与验签、Refresh Token 轮换和前端自动续期。

**建议发布默认值**：会话保持 7 天绝对有效期，普通访问不续期。新版本统一切换，用户重新登录一次。发布前确认可接受单枚会话凭证在有效期内直接访问业务接口，以及停止刷新凭证轮换后失去原有的重放识别能力。

**实施状态**：认证代码已改用 Session Cookie，等待协调发布。迁移前 HTTP 鉴权先验证 JWT，再读取 Redis 当前会话。迁移后仍依赖 Redis，收益来自简化凭证和续期流程。接口见 [HTTP 契约](api.md)，目标规格见 [OpenSpec 变更](../../../openspec/changes/archive/2026-12-03-migrate-auth-to-redis-session/proposal.md)。

## 用户可见行为

- 同一账号在设备 A 和设备 B 登录，最后一次成功写入 Redis 的会话生效。旧设备在下一次 HTTP 鉴权时失去访问资格。已通过鉴权的在途请求按原身份完成。
- 同一浏览器的标签页共享 Session Cookie。打开或重载页面时调用 `/me` 恢复身份。旧标签页发起的业务操作仍绑定它原来的会话，账号切换后返回 `409 AUTH_SESSION_CHANGED`，由页面重新读取身份。原操作不自动重发。
- 退出撤销页面明确指向的会话。已过期或被替换的会话无法撤销接任会话。
- 会话到期后需要重新登录。认证依赖暂不可用时显示服务异常，保留与确认失效不同的恢复路径。

## Redis 会话和凭证

沿用 `AuthSessionStore` 和按账号裁决的模型。使用独立键空间 `liveflow:auth:session:v2:{userId}`，每个账号一条 Hash。MySQL 继续负责账号、密码哈希和业务数据。实例之间通过共享 Redis 验证会话，请求可由任一健康实例处理。 [现有会话结构与原子操作](session.md)

| Redis 字段 | 含义 |
| --- | --- |
| `sessionId` | 每次登录生成的 UUID。供页面、认证态 CSRF、业务作用域和房间 Ticket 绑定使用。 |
| `credentialHash` | 完整 Session Cookie 值的 SHA-256 摘要。服务端用恒定时间比较摘要。 |
| `expiresAtMs` | 会话绝对截止时间，毫秒精度，同时用于设置 Redis Key 的绝对过期。 |

Session Cookie 值为 `s1.<userId>.<secret>`。`userId` 使用规范十进制字符串，作为 Redis 定位信息。`secret` 为 32 字节安全随机数的无填充 Base64URL 编码。校验格式、记录、期限和摘要均通过后，才建立包含 `userId` 和 `sessionId` 的可信请求身份。Cookie 凭证、认证请求头和摘要均不进入日志。 [OWASP 会话标识与 Cookie](https://cheatsheetseries.owasp.org/cheatsheets/Session_Management_Cheat_Sheet.html)

| 操作 | 责任与状态变化 |
| --- | --- |
| 登录 | 密码验证和限流沿用当前逻辑。生成新的公开会话 ID 和秘密，在一次 Lua 操作中替换整条记录并设置绝对过期。Redis 确认后才交付 Cookie。 |
| 请求鉴权 | 一次读取同一条记录的字段，从同一份快照校验凭证与期限。普通请求不写回 Redis、不延长期限。 |
| 退出 | Lua 再次核对请求目标 `sessionId`、已验证凭证的摘要和当前会话，然后原子删除。即使登录发生在鉴权与删除之间，退出也只作用于原目标。 |

Redis 读取使用权威节点。单会话保证以同一权威状态为前提，Redis 异步复制切换导致的写入回退需要单独演练。应用实例无法确认认证状态时拒绝放行。 [Redis 复制行为](https://redis.io/docs/latest/operate/oss_and_stack/management/replication/)

## HTTP 契约

以下路由使用 `/api/v1/auth` 前缀。登录和 `/me` 的响应字段为 `userId`、`username`、`sessionId`、`sessionExpiresAt`。用户 ID 使用十进制字符串，截止时间使用 UTC ISO 8601。登录、`/me` 和两个 CSRF 签发入口使用 `Cache-Control: no-store`。

| 入口 | 请求与成功结果 |
| --- | --- |
| `GET /csrf?scope=pre-auth` | 匿名获取预会话和对应 CSRF，成功返回 `204`。 |
| `POST /register` | 继续使用匿名 CSRF 和现有注册请求，成功返回 `201` 和账号摘要。 |
| `POST /login` | 提交账号密码和匿名 CSRF。返回 `200` 和会话摘要，设置 Session Cookie 与认证态 CSRF Cookie，清除匿名 Cookie。 |
| `GET /me` | 使用 Session Cookie 认证，返回 `200` 和当前会话摘要。用于建立或重新载入页面身份，可省略 `X-Session-Id`。 |
| `GET /csrf?scope=session` | 使用 Session Cookie 和 `X-Session-Id`。身份和会话目标一致后，返回 `204` 并补领绑定该会话的 CSRF Cookie。 |
| `POST /logout` | 使用 Session Cookie、`X-Session-Id` 和认证态 CSRF。保留请求体 `sessionId`，它须与请求头及已认证会话一致。确认撤销后返回 `204`。 |
| `POST /refresh` | 随新版本切换移除，页面恢复和重新读取身份使用 `/me`。 |

生产 Session Cookie 为 `__Host-lf_session`，使用 `HttpOnly`、`Secure`、`SameSite=Lax`、`Path=/`，省略 `Domain`。`Max-Age` 不超过服务端会话剩余时间。登出响应不设置或清除认证 Cookie，Redis 撤销后已保存的 Cookie 无法再次通过鉴权，随后由新登录覆盖或到期。这样迟到的退出响应不会清除新登录的 Cookie。认证态 CSRF 仍使用独立、页面可读且绑定当前会话的 Cookie。本地回环 HTTP 按现有约定显式使用独立开发 Cookie 名称。 [现有来源校验和 CSRF 绑定](security.md)

## 请求身份与跨标签页协调

1. 认证过滤器先验证 Session Cookie，构建当前请求身份。受保护业务请求的 `X-Session-Id` 必须与该身份的 `sessionId` 一致。缺失或格式非法返回 `400`，格式正确但指向另一会话返回 `409`。这个头表达页面的操作目标，认证身份和 CSRF 签名绑定仍来自已验证的 Cookie 会话。
2. 写请求和 CSRF 签发继续按现行规则校验来源。已登录的写请求在业务方法及异步副作用开始前校验会话目标和认证态 CSRF。登录、注册使用独立的匿名预会话及对应 CSRF。业务控制器和内部异步响应继续使用入口已经确认的请求身份。
3. Vue 保存 `/me` 或登录取得的会话摘要。构建请求时固定页面会话 ID。登录和退出继续使用同源 Web Locks，锁持有到响应处理结束。跨页共享会话标记仅用于提示页面重新载入或清理状态。收到旧会话的迟到响应时丢弃结果，避免覆盖新界面。
4. 标签页 A 以甲账号编辑资料，标签页 B 登录乙账号后，A 的请求会带乙的 Cookie 和甲的 `X-Session-Id`。服务端在触发业务之前返回 `409`。页面重新调用 `/me` 获得乙的身份，甲的原操作不自动发送给乙。

| 结果 | 客户端行为 |
| --- | --- |
| `401`，会话凭证缺失、失效或已撤销 | 清理对应页面身份，进入未登录状态。 |
| `409 AUTH_SESSION_CHANGED` | 丢弃旧会话操作，重新调用 `/me`。 |
| `403`，来源或 CSRF 校验失败 | 结束本次操作。来源有效且会话仍一致时可补领 CSRF，由用户重新发起操作。 |
| `503 AUTH_SERVICE_UNAVAILABLE`，或写请求网络结果不明 | 提示暂不可用或结果无法确认。浏览器可用 `/me` 确认当前 Cookie 所对应的身份。`/me` 无法恢复未收到的登录凭证，登录和退出都不自动重发。 |

## WebSocket 与实施范围

房间 Ticket 的申请入口从请求身份取得 `userId`、`sessionId`，继续签发绑定账号、会话和房间的一次性票据。握手继续校验来源，连接首帧兑换 Ticket 并确认会话仍有效。现有连接按配置复查会话。当前代码默认复查间隔为 15 秒，验收以实配间隔、调度和 Redis 响应下的观测结果为准。 [房间接收协议](../room-messages/api.md#websocket-接收协议) · [复查实现](../../../backend/liveflow-api/src/main/java/com/liveflow/api/room/message/RoomSocketHandler.java#L102)

| 位置 | 实施任务 |
| --- | --- |
| `liveflow-core` / `liveflow-infrastructure` | 落地新会话凭证、Redis 快照读取及原子替换和撤销。保留供 Ticket 和 WebSocket 使用的当前会话检查。 |
| `liveflow-api` | 将 JWT 身份入口切换为 Session Cookie，请求上下文暴露已验证的账号与会话。调整认证控制器、CSRF 过滤器以及资料、房间、弹幕入口对身份的读取。 |
| `frontend` | 页面恢复改用 `/me`，业务请求提交 `X-Session-Id`。保留登录和退出协调，移除内存 Access Token、自动刷新及因换发凭证而触发的请求重发。 |
| OpenSpec 与设计文档 | 实施变更中更新认证规格、HTTP 契约、CSRF 与房间接口的身份来源。 |

## 发布与回滚

1. 确认 7 天绝对有效期和统一重新登录的发布约定。新旧版本分别准备可用构建物。新版本全体实例使用同一 Redis、同一 CSRF 签发与验签配置和同一可信 Origin。预先验证两个实例对同一 Cookie 得出一致身份。
2. 从入口摘除旧 HTTP 和 WebSocket 流量，等待已获鉴权的 HTTP 请求完成，关闭旧长连接，确认旧实例无法继续写入认证会话。旧版键为 `liveflow:auth:session:{<userId>}`，新版键为 `liveflow:auth:session:v2:{<userId>}`。前后端成对开放后，旧页面重新载入并登录。
3. 回滚前摘除新版流量并关闭新版 WebSocket。旧入口恢复前，确认旧版连接到空的有效会话命名空间，或分批失效其中属于旧认证的键，复查无残留且无实例在并发写入。只操作认证会话键，账号表、房间数据和其他 Redis 键继续保留。然后成对恢复旧前后端，用户重新登录。回滚后再次上线新版前，同样确认新版目标键空间中的上次发布凭证已失效。
4. 检查旧版 Cookie 和 Bearer 在新版均无法认证，旧版回滚后被撤销的历史凭证仍无法通过鉴权。使用同一账号重新登录，检查 `/me`、资料修改和房间 Ticket。监测登录及退出成功率、`401`、`409`、`403`、`503`、Redis 鉴权延迟和异常关闭。

Redis 异步复制下，提升尚未收到撤销或替换写入的副本可能恢复旧会话记录。拒绝读副本能避免读到常态复制滞后，故障切换期间若业务要求旧凭证严格失效，需在重新开放认证流量前隔离或失效可能回退的会话。 [Redis 复制行为](https://redis.io/docs/latest/operate/oss_and_stack/management/replication/)

## 验收清单

| 场景 | 通过条件 |
| --- | --- |
| 跨实例并发登录 | 两个实例同时处理同一账号的登录，最终只有 Redis 最后提交的凭证可用。随后用旧凭证退出，新会话仍有效。 |
| 同浏览器切换会话 | 旧标签页的保存、退出和 Ticket 申请不会作用到新会话。验证 CSRF 已是新会话值时，旧页面会话标识仍会被拒绝。 |
| 响应延迟 | 旧页迟到的业务响应不会覆盖新界面，迟到的退出响应不会清除新 Cookie。 |
| 重载与到期 | 重载可用 `/me` 恢复，业务请求不延长原会话期限，到期后需重新登录。 |
| Redis 故障及写入结果不明 | 依赖中断时返回 `503` 并拒绝业务请求。模拟响应丢失，客户端不自动重发登录、退出或被拒绝的业务写操作。 |
| WebSocket 撤销 | 被替换的会话无法兑换旧 Ticket。已建立连接按复查规则停止接收，接任会话仍可申请 Ticket 并连接。 |
| 切换与回滚 | 迁移前的 Cookie 与 JWT 均无法在切换或回滚后恢复认证。新登录、退出和房间连接能正常运行。 |


## 本地验证记录

- 后端回归通过 73 项，其中认证和业务集成测试 41 项。另有 4 项可选房间缓存集成测试未启用。弹幕并发测试等待目标分区的准入快照就绪后发起请求，仍验证重复提交的真实发布结果。
- 两台本地应用共享同一 Redis 测试库，使用真实 Chrome 验证页面重载、跨标签页退出及换账号、旧页面写请求拒绝、跨实例会话接管，以及登录已提交但响应丢失后不自动重发。
- 使用迁移前构建物验证凭证隔离。失效旧测试账号的旧版会话记录后，旧 JWT 和 Refresh Cookie 无法恢复认证，同一账号可重新登录。
- 在独立 Redis 主从中隔离副本、提交会话替换，再提升副本，确认它仍保留旧会话记录。该演练验证了异步复制边界，生产切换和生产故障演练随发布进行。
