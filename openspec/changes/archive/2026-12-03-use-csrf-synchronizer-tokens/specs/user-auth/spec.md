## ADDED Requirements

### Requirement: 匿名预会话生命周期与限流

系统 MUST 为匿名预会话生成随机凭证及会话绑定的 CSRF 令牌，从创建起固定 15 分钟到期。匿名签发 MUST 复用有效预会话及原令牌，不延长会话期限。新建 MUST 按可信请求来源执行独立限流，复用不得计算为新建。超限 MUST 返回不可缓存的 `429 AUTH_RATE_LIMITED` 和整数秒 `Retry-After`，且不得创建预会话。认证依赖或限流状态无法确认时 MUST 返回 `503 AUTH_SERVICE_UNAVAILABLE`。

登录 MUST 在账号和密码以及匿名令牌均校验成功后使匿名预会话失效，随后才提交新认证会话。认证会话写入未经确认时不得交付认证 Cookie。注册成功时原匿名会话仍可用于登录。

#### Scenario: 复用与新建限流

- **WHEN** 同一来源已达到匿名预会话新建限制，一个请求携带有效预会话，另一个请求没有有效预会话
- **THEN** 前者返回原令牌和原期限，后者收到带 `Retry-After` 的 `429`，没有新建预会话

#### Scenario: 匿名会话已到期或已消费

- **WHEN** 注册或登录提交已到期或在成功登录时已失效的匿名预会话凭证及原令牌
- **THEN** 返回 `403 AUTH_CSRF_INVALID`，账号及当前认证会话保持原样

#### Scenario: 匿名会话失效后无法确认登录写入

- **WHEN** 登录已使匿名预会话失效，但服务端无法确认新认证会话写入
- **THEN** 返回 `503 AUTH_SERVICE_UNAVAILABLE` 且不交付认证 Cookie，用户下次主动登录时可以初始化有效的匿名预会话

## MODIFIED Requirements

### Requirement: 认证接口与浏览器凭证

系统 MUST 提供 `GET /api/v1/auth/csrf`、`POST /api/v1/auth/register`、`POST /api/v1/auth/login`、`POST /api/v1/auth/logout` 和 `GET /api/v1/auth/me`。受保护 HTTP 接口 MUST 使用 Session Cookie 认证。登录与 `/me` 成功 MUST 返回 `200`、`Cache-Control: no-store` 和 JSON `{userId, username, sessionId, sessionExpiresAt}`，`userId` 为十进制字符串，`sessionExpiresAt` 为 UTC ISO 8601。登录另设置 Session Cookie。旧 `/refresh` 接口和 Bearer 凭证不得建立认证。

受保护业务请求、认证态 CSRF 获取和退出 MUST 携带 `X-Session-Id`，系统 MUST 在凭证确认后验证其与可信会话一致。缺失、重复或格式非法返回 `400 INVALID_REQUEST`，有效格式但会话不一致返回 `409 AUTH_SESSION_CHANGED`。`/me` 可省略该头，用于建立页面身份。客户端提供的标识只用于校验操作目标。

CSRF 获取 GET MUST 接收且仅接收一个合法 `scope`，允许 `pre-auth` 和 `session`。缺失、重复或非法的 `scope` 返回 `400 INVALID_REQUEST`。两个用途成功均 MUST 返回 `200`、`Cache-Control: no-store` 和 JSON `{"token":"<CSRF Token>"}`。`pre-auth` 在成功新建匿名预会话时设置匿名预会话 Cookie，复用时交付该会话中的原令牌。`session` MUST 验证当前 Session Cookie 和页面会话标识，只读返回当前会话中的原令牌。认证失败不得交付令牌或撤销会话。

每个匿名及认证会话 MUST 持有独立、不可预测的服务端 CSRF 令牌。登录成功 MUST 清除匿名 Cookie，并在新认证会话中建立新的 CSRF 令牌。注册、登录、退出与受保护业务写请求 MUST 在业务副作用前取对应的服务端会话令牌，与唯一的 `X-CSRF-TOKEN` 头做恒定时间比较。CSRF 令牌只能通过 JSON 交付，生产匿名与认证凭证 Cookie 使用独立的 `__Host-` 名称，两者均为 `HttpOnly`、`Secure`、`SameSite=Lax`、`Path=/`，省略 `Domain`。生产 Session Cookie 名称为 `__Host-lf_session`，其有效期不得超过会话绝对截止时间。`X-XSRF-TOKEN` 和旧 CSRF Cookie 均不能替代 `X-CSRF-TOKEN`。

浏览器来源明确不匹配或为 `null` 时 MUST 拒绝写请求和令牌获取。缺少来源头时仍执行适用的凭证与 CSRF 校验。令牌值不得进入 URL、日志、指标标签或错误响应。

#### Scenario: 初始化与登录凭证交付

- **WHEN** 浏览器请求 `scope=pre-auth`，再携带有效匿名凭证、`X-CSRF-TOKEN` 和正确账号密码登录
- **THEN** 初始化返回不可缓存的 `200` JSON，登录返回 `200`、会话摘要和新 Session Cookie，匿名 Cookie 被清除，新认证会话的令牌可通过 `scope=session` 取得

#### Scenario: 请求缺少有效 CSRF

- **WHEN** 注册、登录、退出或受保护业务写请求的其他前置条件有效，但令牌头缺失、重复、格式无效或与会话令牌不一致，包括只提供旧 Cookie 和旧请求头的情况
- **THEN** 返回 `403 AUTH_CSRF_INVALID`，账号、会话和业务状态均保持原样

#### Scenario: 跨会话或跨来源的请求

- **WHEN** 请求的页面会话标识匹配但令牌来自旧会话，或请求携带不受信任的来源
- **THEN** 返回 `403 AUTH_CSRF_INVALID`，保留当前会话及凭证

#### Scenario: 补领认证态 CSRF

- **WHEN** 两个标签页凭同一有效 Session Cookie 和页面会话标识请求 `scope=session`，请求落在相同或不同实例
- **THEN** 都返回同一个不可缓存的 JSON 令牌，Session Cookie 和会话截止时间保持原样，相同令牌可在任一实例校验

#### Scenario: 补领凭证无效或目标会话变化

- **WHEN** 认证态获取携带无效凭证，或有效 Cookie 搭配旧会话标识
- **THEN** 分别返回 `401` 或 `409 AUTH_SESSION_CHANGED`，不交付令牌或撤销当前会话

### Requirement: Vue 登录态与多标签协调

Vue MUST 提供账号密码登录、恢复中的状态、当前用户展示和退出操作。共享 Cookie 的标签页 MUST 串行执行登录和退出，并协调匿名初始化和使用匿名凭证的写入。页面 MUST 保存当前会话摘要，发起受保护操作时固定其会话标识。CSRF 令牌 MUST 只保存在当前标签页内存，按匿名用途或当前页面会话关联。对于同一认证会话的在途获取，Vue MUST 合并重复读取。身份切换、退出或认证失效时 MUST 清理对应令牌，旧会话的迟到响应不得写入新状态。遇到会话切换时必须重新读取身份及令牌，原操作不得自动重发。登录和退出结果不明确时不得自动重试。

#### Scenario: 页面重载恢复登录

- **WHEN** 页面重载且浏览器仍持有有效 Session Cookie
- **THEN** 页面调用 `/me` 恢复身份并展示已登录视图，随后可以按会话获取令牌并写入，无需续期

#### Scenario: 旧页操作使用新登录的 Cookie

- **WHEN** 页面发起属于旧会话的操作，而浏览器已经携带另一个会话的有效 Cookie
- **THEN** 返回 `409 AUTH_SESSION_CHANGED`，原操作未执行。页面重新读取身份及令牌，不自动重发原操作

#### Scenario: 获取令牌的旧响应迟到

- **WHEN** 页面收到旧会话的令牌响应前已切换身份、退出或确认认证失效
- **THEN** 不将旧令牌写入新的页面状态

#### Scenario: 认证失败和开发入口

- **WHEN** 用户凭证失效、限流、服务暂不可用，或打开本地开发检查页
- **THEN** 登录视图展示相应错误或恢复动作，保留现有的本地开发检查能力

#### Scenario: 登录超限时显示等待信息

- **WHEN** 登录接口返回 `429 AUTH_RATE_LIMITED` 和有效的 `Retry-After`
- **THEN** 页面提示服务端指定的等待秒数
