# CSRF 同步器令牌方案

**状态**：同步器令牌模式已实现，待协调发布。本次沿用现有 Redis 会话仓储。将 Servlet 会话交给 Spring Session 管理属于后续独立决策。

**迁移基线**：旧版使用绑定会话的 HMAC 签名双提交，Vue 读取 CSRF Cookie 并通过 `X-XSRF-TOKEN` 回传，匿名预会话通过签名自校验。新版契约见 [安全设计](security.md) 和 [HTTP 接口](api.md)。

## 会话中的令牌

每次建立会话时，服务端生成一枚 32 字节安全随机令牌，以无填充 Base64URL 编码保存。Vue 通过 JSON 获取副本，保存在当前标签页内存，通过 `X-CSRF-TOKEN` 提交。认证凭证及匿名预会话凭证继续通过 HttpOnly Cookie 传递。 [令牌传递规则](#接口契约) · [OWASP 同步器令牌模式](https://cheatsheetseries.owasp.org/cheatsheets/Cross-Site_Request_Forgery_Prevention_Cheat_Sheet.html#synchronizer-token-pattern)

| 会话 | 服务端记录 | 生命周期 |
| --- | --- | --- |
| 匿名预会话 | Redis 短期记录，以随机匿名凭证的摘要定位，保存 `csrfToken` 和 `expiresAtMs` | 创建起固定 15 分钟。读取时复用已有令牌，成功登录后失效。可在注册成功后继续用于登录。 |
| 认证会话 | 现有账号级 Redis 记录新增 `csrfToken`，与 `sessionId`、`credentialHash`、`expiresAtMs` 一起写入 | 每次成功登录签发新凭证并原子替换当前会话。令牌随退出、接管或 7 天绝对到期失效。 |

认证身份、截止时间与 CSRF Token 从同一次 Redis 会话快照取得。服务端只在签发接口的 JSON 中交付令牌，不把令牌放进 URL、日志、指标标签或公开错误。现有账号单会话裁决和房间 Ticket 校验继续使用共享会话仓储，业务请求读取不增加 Redis 往返。 [当前会话结构](session.md)

## 接口契约

表中路径均以 `/api/v1/auth` 为前缀。`scope` 必须恰好出现一次，取值 `pre-auth` 或 `session`。两种获取方式均返回 `200`、`Content-Type: application/json`、`Cache-Control: no-store` 和 `{"token":"<CSRF Token>"}`。CSRF JSON 由同源 Vue 读取，保持现有可信来源检查，生产使用 HTTPS。

| 入口 | 客户端输入 | 服务端行为 |
| --- | --- | --- |
| `GET /csrf?scope=pre-auth` | 可选匿名预会话 Cookie | 有效时返回原令牌。缺失或已到期时申请新建额度，建立匿名预会话并设置 HttpOnly Cookie。 |
| `POST /register`、`POST /login` | 匿名 Cookie、`X-CSRF-TOKEN` 和现有 JSON 请求体 | 核对匿名会话及令牌后才处理账号和密码。注册继续返回原账号摘要。登录返回原会话摘要，设置新 Session Cookie 并清除匿名 Cookie。 |
| `GET /me` | Session Cookie | 恢复身份，返回原会话摘要。Vue 用摘要中的 `sessionId` 申请该会话的令牌。 |
| `GET /csrf?scope=session` | Session Cookie、`X-Session-Id` | 确认来源及当前会话目标后只读返回已有令牌。 |
| `POST /logout` | Session Cookie、`X-Session-Id`、目标会话请求体和 `X-CSRF-TOKEN` | 验证后原子撤销目标会话，返回 `204`。退出响应不写 Cookie。 |

业务写请求继续提交 `X-Session-Id`。例如创建房间时，浏览器自动携带 Session Cookie，Vue 主动提交页面会话标识和 CSRF Token。房间正文沿用 [创建房间接口](../room/api.md#创建房间)。

```http
POST /api/v1/rooms
Cookie: __Host-lf_session=<会话凭证>
X-Session-Id: 4e28b81c-56ae-4f34-b775-fecb71f437b2
X-CSRF-TOKEN: <当前会话的 CSRF Token>
Content-Type: application/json

{"title":"LiveFlow"}
```

生产保留 `__Host-lf_pre` 和 `__Host-lf_session` 两类 HttpOnly Cookie，使用 `Secure`、`SameSite=Lax`、`Path=/` 并省略 `Domain`。匿名 Cookie 内容改为可定位短期 Redis 记录的随机凭证。本地回环沿用现有独立 Cookie 命名约定。Vue 结束对 `__Host-lf_csrf_pre`、`__Host-lf_csrf` 和 `X-XSRF-TOKEN` 的依赖。 [现有 Cookie 属性](api.md#cookie-与-csrf)

## 请求处理与并发边界

1. **写请求先验证来源和会话。** 来源按现行 `Origin`／`Referer` 规则验证。认证态请求用 Cookie 建立可信身份，再核对 `X-Session-Id`，最后将 `X-CSRF-TOKEN` 与同一 Redis 快照的值恒定时间比较。登录和注册按匿名会话执行相同的令牌校验。只有校验通过才进入业务或启动异步副作用。
2. **登录替换会话。** 密码及其他前置校验通过后，消费当前匿名预会话，再原子写入账号的新认证会话和令牌。匿名记录和账号记录属于不同的 Redis 操作。若匿名会话已消费但新会话写入失败或未确认，返回相应错误，下一次用户主动登录先重新获取匿名会话。只有 Redis 确认新会话写入后才返回认证 Cookie。
3. **Vue 按会话保存内存令牌。** 登录成功和页面恢复后获取认证态令牌，同一页面对同一会话合并在途读取。通过当前会话 ID 和页面状态丢弃迟到响应。切换身份、退出或确认认证失效时清空对应内存令牌。原业务写请求自身不自动重发。
4. **共享 Cookie 的操作继续协调。** 登录和退出沿用现有同源 Web Locks。匿名凭证初始化及使用匿名凭证的提交通过同一锁协调，避免两个标签页分别创建匿名 Cookie 后，旧响应覆盖另一页正在使用的 Cookie。认证态令牌获取可并行，服务端复用同一枚令牌且不改变会话期限。
5. **匿名记录按期限和来源控制。** 分配使用固定 TTL。仅在新建时按可信来源裁决额度，复用已有记录不消耗新建额度。本地联调初值为每来源每 60 秒 30 次，可通过环境变量调整。发布前根据共享出口流量和 Redis 容量复核。写入或依赖状态无法确认时返回 `503`。

| 条件 | 结果 |
| --- | --- |
| `scope`、必需的页面会话头缺失、重复或格式非法 | `400 INVALID_REQUEST` |
| 认证凭证无效、会话到期或已撤销 | `401`，前端清除对应身份与令牌 |
| CSRF Token 缺失、重复、不匹配，匿名预会话无效，或来源不可信 | `403 AUTH_CSRF_INVALID`，业务状态保持原样 |
| Cookie 已属于新会话，操作目标仍是旧会话 | `409 AUTH_SESSION_CHANGED`，重新读取身份和令牌 |
| 匿名会话新建额度已用完 | `429 AUTH_RATE_LIMITED`，返回 `Retry-After` |
| Redis 认证、令牌存储或写入结果无法确认 | `503 AUTH_SERVICE_UNAVAILABLE`，业务拒绝放行 |

## 切换与验收

前后端协调切换。旧版 Cookie-to-header 客户端需要重新载入。认证 Redis 键空间从 `liveflow:auth:session:v2:{userId}` 切换到 `liveflow:auth:session:v3:{userId}`，用户统一重新登录。认证令牌与匿名预会话切换同步进行，旧版前端只与使用旧契约的后端配对。回滚时先停止新版认证流量并排空旧连接，再成对恢复旧前后端和原有 HMAC 签发配置。旧版恢复接流前失效残留 v2 会话，使用新的旧版签发密钥或等待 15 分钟使旧匿名凭证失效。再次上线新版前隔离上次发布遗留的 v3 会话。发布前确认统一重新登录及匿名会话新建额度。 [现有认证切换边界](redis-session-migration.md#发布与回滚)

| 场景 | 通过条件 |
| --- | --- |
| 匿名初始化、注册和登录 | 重复获取返回同一令牌。有效令牌可注册或登录，缺失、失效及登录成功后重复使用旧匿名凭证均无法触发写入。 |
| 页面重载与跨实例访问 | 先由 `/me` 建立目标，再获取同一令牌。不同实例返回或验证同一会话令牌，读取不延长绝对期限。 |
| 同一浏览器多标签页 | 同时获取认证态令牌互不影响。旧页面携带新 Cookie 发送写请求返回 `409`，迟到令牌不会覆盖新页面内存。 |
| 跨来源、错误令牌和退出 | 不可信来源或错误令牌返回 `403`。退出后原 Cookie 和令牌失效，迟到退出响应保留新登录的 Cookie。 |
| Redis 故障及切换回滚 | 认证或令牌状态不明时返回 `503`。旧客户端不会被误认为已完成新契约写入，原账号可在切换或回滚后重新登录。 |

## 本地联调记录

- 本地窗口验证了 `30 次/60 秒` 的初值。达到上限后，新建返回 `429` 与 `Retry-After`，已有匿名会话仍可取得原令牌。这个初值需按生产共享出口规模复核。
- 两台本地应用共享 Redis。Chrome 验证了重载、跨标签页登出与换账号、旧令牌响应迟到后仍能用新令牌保存、跨实例获取和验证同一令牌，以及登录响应丢失时不重发登录。
- 使用迁移前构建物验证新旧会话键空间隔离，撤销旧测试账号的 v2 会话后，回滚入口无法继续使用原凭证。OpenSpec 同步和归档顺序使用临时规格副本验证。
