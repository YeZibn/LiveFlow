## ADDED Requirements

### Requirement: 会话绝对期限与版本切换

登录会话 MUST 从创建起最多有效 7 天，读取业务数据、恢复页面或补领 CSRF 均 MUST 保持原截止时间。到期后重新登录才可建立新会话。部署切换及回滚 MUST 使迁移前及切换时的旧认证凭证无法恢复认证，保留原账号及业务数据。

#### Scenario: 持续使用到达会话截止时间

- **WHEN** 同一会话在截止时间前持续访问业务接口，随后再次请求 `/me`
- **THEN** 先前访问未延长截止时间，在截止时间后返回 `401`

#### Scenario: 切换或回滚后使用旧凭证

- **WHEN** 前后端完成认证切换或回滚，客户端发送切换前或被替换版本颁发的旧凭证
- **THEN** 旧凭证无法访问受保护接口或恢复认证，原账号仍可重新登录

## MODIFIED Requirements

### Requirement: 认证接口与浏览器凭证

系统 MUST 提供 `GET /api/v1/auth/csrf`、`POST /api/v1/auth/register`、`POST /api/v1/auth/login`、`POST /api/v1/auth/logout` 和 `GET /api/v1/auth/me`。受保护 HTTP 接口 MUST 使用 Session Cookie 认证。登录与 `/me` 成功 MUST 返回 `200`、`Cache-Control: no-store` 和 JSON `{userId, username, sessionId, sessionExpiresAt}`，`userId` 为十进制字符串，`sessionExpiresAt` 为 UTC ISO 8601。登录另设置 Session Cookie。旧 `/refresh` 接口和 Bearer 凭证不得建立认证。

受保护业务请求、认证态 CSRF 补领和退出 MUST 携带 `X-Session-Id`，系统 MUST 在凭证确认后验证其与可信会话一致。缺失或格式非法返回 `400 INVALID_REQUEST`，有效格式但会话不一致返回 `409 AUTH_SESSION_CHANGED`。`/me` 可省略该头，用于建立页面身份。客户端提供的标识只用于校验操作目标。

CSRF 签发 GET MUST 接收且仅接收一个合法 `scope`，允许 `pre-auth` 和 `session`。缺失、重复或非法的 `scope` 返回 `400 INVALID_REQUEST`。匿名签发 MUST 返回不可缓存的 `204`，复用仍有效的匿名预会话及其签名 CSRF，缺失或失效时重新签发。认证态补领 MUST 验证当前 Session Cookie 和页面会话标识，只读确认会话后返回不可缓存的 `204` 及当前会话的认证态 CSRF Cookie。认证失败不得签发 Cookie 或撤销会话。

注册和登录 MUST 验证匿名预会话及其绑定的 CSRF。登录成功 MUST 清除匿名 Cookie，并签发绑定本次新会话的认证态 CSRF。受保护业务写请求与退出 MUST 在发生业务副作用前校验认证态 CSRF，使用已验证身份中的会话 ID 作为签名绑定依据。各写入口 MUST 比较预期用途的 Cookie 与头 `X-XSRF-TOKEN` 并验证签名。浏览器来源明确不匹配或为 `null` 时 MUST 拒绝写请求和签发。缺少来源头时仍执行相应凭证与 CSRF 校验。

生产 Session Cookie MUST 使用 `__Host-lf_session`。Session Cookie 和匿名预会话 Cookie MUST 为 `HttpOnly`，匿名与认证态 CSRF Cookie MUST 可由同源 Vue 读取。四种 Cookie MUST 使用不同的 `__Host-` 名称、`Secure`、`SameSite=Lax`、`Path=/` 并省略 `Domain`。Session Cookie 与认证态 CSRF 的有效期不得超过会话截止时间。

#### Scenario: 初始化与登录凭证交付

- **WHEN** 浏览器请求 `scope=pre-auth`，再携带有效匿名 CSRF 和正确账号密码登录
- **THEN** 初始化返回 `204`，登录返回 `200`、会话摘要、新 Session Cookie 和绑定此会话的认证态 CSRF，并清除匿名 Cookie

#### Scenario: 请求缺少有效 CSRF

- **WHEN** 注册、登录、退出或受保护业务写请求的其他前置条件均有效，但 CSRF 缺失、格式错误、签名无效、Cookie 与头不匹配，或用途不符
- **THEN** 返回 `403 AUTH_CSRF_INVALID`，账号、会话和业务状态均保持原样

#### Scenario: 跨会话或跨来源的请求

- **WHEN** 请求的页面会话标识匹配但 CSRF 绑定旧会话，或请求携带不受信任的来源
- **THEN** 返回 `403 AUTH_CSRF_INVALID` 并保留当前会话及其凭证

#### Scenario: 补领认证态 CSRF

- **WHEN** 请求 `scope=session` 并携带有效 Session Cookie 和匹配的页面会话标识
- **THEN** 返回当前会话的认证态 CSRF，已有 Session Cookie 及截止时间保持原样

#### Scenario: 补领凭证无效或目标会话变化

- **WHEN** 认证态补领携带无效凭证，或有效 Cookie 搭配旧会话标识
- **THEN** 分别返回 `401` 或 `409 AUTH_SESSION_CHANGED`，不签发 Cookie 或撤销当前会话

### Requirement: 单账户单登录

系统 MUST 只承认每个账号最后一次成功提交的登录会话。每次登录成功 MUST 签发独立的会话凭证。Session Cookie MUST 通过当前会话及绝对期限验证后才能访问受保护接口。登录 MUST 按原始用户名精确匹配，账号密码错误 MUST 使用统一错误响应。登录 MUST 在格式校验后、密码校验前，按原样账号和可信来源 IP 执行独立的固定窗口。默认各 60 秒，分别最多 5 次和 15 次，从各维度首次计数起计算。两个维度 MUST 一起裁决，全部通过才同时计数，拒绝不扣任一维度的额度，也不延长窗口。超限 MUST 返回不可缓存的 `429 AUTH_RATE_LIMITED` 和整数秒 `Retry-After`，取所有已超限维度中最长的剩余时间，向上取整且最少 1 秒。限流状态无法确认时 MUST 返回 `503 AUTH_SERVICE_UNAVAILABLE`。

#### Scenario: 新设备登录覆盖原设备

- **WHEN** 同一账号先在电脑登录，再在手机成功登录
- **THEN** 手机可查询当前用户，电脑持有的旧 Session Cookie 返回 `401`，电脑的退出请求不改变手机会话

#### Scenario: 两个实例并发登录

- **WHEN** 不同实例同时收到同一账号的有效登录并完成提交
- **THEN** 后续鉴权只接受最后成功提交的会话

#### Scenario: 密码错误与限流

- **WHEN** 用户名不存在或密码不匹配，或调用方达到认证限流条件
- **THEN** 凭证错误返回 `401 AUTH_INVALID_CREDENTIALS`，触发限流时返回 `429 AUTH_RATE_LIMITED` 及 `Retry-After`，当前会话保持有效

#### Scenario: 大小写不同的账号分别登录

- **WHEN** 分别注册 `Alice` 和 `alice` 并使用各自的准确拼写和正确密码登录
- **THEN** 两次登录归属不同用户 ID，`/me` 返回相应的原始拼写。交换拼写或密码造成凭证不匹配时返回 `401 AUTH_INVALID_CREDENTIALS`

#### Scenario: 两个登录维度分别达到上限

- **WHEN** 同一登录请求的账号和来源窗口均已满，且截止时间不同
- **THEN** 返回较长的剩余等待秒数，两个计数与截止时间均不因拒绝而改变

#### Scenario: 大小写不同的账号分别计入额度

- **WHEN** 原样账号 `Alice` 耗尽账号额度，随后从仍有来源额度的 IP 使用 `alice` 发起格式有效的请求
- **THEN** `alice` 使用独立的账号额度

#### Scenario: 无法确认登录限流状态

- **WHEN** 格式有效的登录请求无法确认限流状态
- **THEN** 返回 `503 AUTH_SERVICE_UNAVAILABLE`，本次不继续校验密码或替换会话

### Requirement: 指定会话退出与依赖故障处理

退出 MUST 验证 Cookie、请求头、请求体 `sessionId` 和认证态 CSRF，并在原子撤销时再次核对当前会话及已验证凭证。成功后 MUST 返回 `204`。退出响应不得设置或清除认证 Cookie。认证依赖不可用或写入结果无法确认时 MUST 返回 `503 AUTH_SERVICE_UNAVAILABLE`，受保护资源拒绝放行。

#### Scenario: 旧标签页携带新会话 Cookie 退出

- **WHEN** 退出请求的目标指向旧会话，浏览器携带的新会话 Cookie 和认证态 CSRF 均有效
- **THEN** 返回 `409 AUTH_SESSION_CHANGED`，保留新会话及其 Cookie

#### Scenario: 新登录先于原会话撤销提交

- **WHEN** 退出已通过入口校验，但在删除前另一次登录已经替换原会话
- **THEN** 退出不删除接任会话，也不改变其 Cookie

#### Scenario: 成功退出响应晚于新登录响应

- **WHEN** 原会话已被成功删除，但 `204` 晚于新会话的登录响应到达
- **THEN** 退出响应不改写新 Cookie，新会话保持有效

#### Scenario: 无法取得权威会话状态

- **WHEN** 请求需要校验或变更会话，但认证依赖不可用或无法确认写入结果
- **THEN** 系统返回 `503`，不返回受保护数据，也不确认认证操作成功

### Requirement: Vue 登录态与多标签协调

Vue MUST 提供账号密码登录、恢复中的状态、当前用户展示和退出操作。共享 Cookie 的标签页 MUST 串行执行登录和退出。页面 MUST 保存当前会话摘要，发起受保护操作时固定其会话标识，认证失败或延迟返回只作用于对应的请求和会话。遇到会话切换时必须重新读取身份，原操作不得自动重发。登录和退出结果不明确时不得自动重试。

#### Scenario: 页面重载恢复登录

- **WHEN** 页面重载且浏览器仍持有有效 Session Cookie
- **THEN** 页面调用 `/me` 恢复身份并展示已登录视图，无需续期

#### Scenario: 旧页操作使用新登录的 Cookie

- **WHEN** 页面发起属于旧会话的操作，而浏览器已经携带另一个会话的有效 Cookie 和认证态 CSRF
- **THEN** 系统返回 `409 AUTH_SESSION_CHANGED`，原操作未执行。页面重新读取身份，不自动重发原操作

#### Scenario: 认证失败和开发入口

- **WHEN** 用户凭证失效、限流、服务暂不可用，或打开本地开发检查页
- **THEN** 登录视图展示相应错误或恢复动作，保留现有的本地开发检查能力

#### Scenario: 登录超限时显示等待信息

- **WHEN** 登录接口返回 `429 AUTH_RATE_LIMITED` 和有效的 `Retry-After`
- **THEN** 页面提示服务端指定的等待秒数

## REMOVED Requirements

### Requirement: 续期与重放识别

**Reason**：HTTP 鉴权改用一个可撤销的 Session Cookie，移除 Access Token、Refresh Token 及对应轮换流程。

**Migration**：前后端协调切换后重新登录，页面恢复调用 `/me`。退出、替换和绝对到期继续使对应会话失效。
