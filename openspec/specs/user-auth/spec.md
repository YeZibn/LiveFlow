# user-auth Specification

## Purpose

为 LiveFlow 的 Vue 客户端建立统一的已有账号认证能力，覆盖密码登录、页面恢复、受保护的 HTTP 请求、会话撤销和退出，并以同步器令牌保护浏览器写请求，并确保换设备登录或会话撤销后可以按会话边界拒绝旧请求。

## Requirements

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

### Requirement: 账号密码自助注册

系统 MUST 接受 `POST /api/v1/auth/register` 的 `username` 和 `password` 两个字符串字段。账号 MUST 原样匹配 `[A-Za-z0-9][A-Za-z0-9_]{2,31}`。新密码 MUST 为 10–25 个 ASCII `0x21–0x7E` 字符，且含大写字母、小写字母、数字和至少一个该范围内的标点。账号名按原始拼写唯一。写入成功 MUST 返回 `201`、十进制字符串 `userId`、原样 `username` 和 `Cache-Control: no-store`，登录会话由登录接口建立。

#### Scenario: 注册成功并使用新账号登录

- **WHEN** 匿名用户用有效 CSRF 提交合法且未被使用的账号名和密码
- **THEN** 注册返回 `201` 与新账号摘要，用户随后可用准确的账号名和密码登录

#### Scenario: 密码或请求格式错误

- **WHEN** 请求含未知字段、字段缺失或类型无效，或密码长度、字符范围或字符组合不符合要求
- **THEN** 注册返回 `400 INVALID_REQUEST`，数据库中无本次创建的账号

#### Scenario: 完全同名并发注册

- **WHEN** 两个合法注册请求同时提交完全相同的账号名
- **THEN** 一个请求返回 `201`，另一个返回 `409 AUTH_USERNAME_ALREADY_EXISTS`，账号只创建一次

### Requirement: 注册限流与故障处理

系统 MUST 在计算密码哈希前按可信来源 IP 对格式有效的注册提交限流。初始设置为 600 秒固定窗口内最多 10 次，注册和登录分别计数。超限 MUST 返回 `429 AUTH_RATE_LIMITED` 和以整数秒表示的 `Retry-After`。所需的限流或写入依赖不可用，或写入结果无法确认时，系统 MUST 返回 `503 AUTH_SERVICE_UNAVAILABLE`。

#### Scenario: 注册超过来源额度

- **WHEN** 同一来源用完当前注册窗口的可用次数，再提交格式有效的注册请求
- **THEN** 接口返回 `429` 与剩余等待秒数，本次请求无法创建账号

#### Scenario: 注册依赖不可用

- **WHEN** 系统无法检查注册限流或确认账号写入
- **THEN** 接口返回 `503`，前端提示用户稍后再试，写入结果不明确时可先尝试登录

### Requirement: Vue 注册表单

Vue MUST 在当前登录入口提供注册及返回登录的操作。表单包含账号、密码和确认密码，两个密码框默认隐藏，各自可以显示或隐藏。两次密码 MUST 逐字符一致才提交。注册成功后 MUST 清空两份密码，切回登录并按原样预填账号名。注册失败时 MUST 提示有效的错误和处理方式。

#### Scenario: 确认密码不一致

- **WHEN** 用户提交两个密码输入不同的注册表单
- **THEN** 页面提示两次密码不一致，注册请求保持未提交

#### Scenario: 分别切换密码可见性

- **WHEN** 用户操作任一密码框的显示或隐藏按钮
- **THEN** 只改变对应输入框的可见状态，两处输入值保持原样

#### Scenario: 注册后返回登录

- **WHEN** 注册成功
- **THEN** 页面清空两个密码框，回到登录表单并预填原样用户名

### Requirement: 会话绝对期限与版本切换

登录会话 MUST 从创建起最多有效 7 天，读取业务数据、恢复页面或补领 CSRF 均 MUST 保持原截止时间。到期后重新登录才可建立新会话。部署切换及回滚 MUST 使迁移前及切换时的旧认证凭证无法恢复认证，保留原账号及业务数据。

#### Scenario: 持续使用到达会话截止时间

- **WHEN** 同一会话在截止时间前持续访问业务接口，随后再次请求 `/me`
- **THEN** 先前访问未延长截止时间，在截止时间后返回 `401`

#### Scenario: 切换或回滚后使用旧凭证

- **WHEN** 前后端完成认证切换或回滚，客户端发送切换前或被替换版本颁发的旧凭证
- **THEN** 旧凭证无法访问受保护接口或恢复认证，原账号仍可重新登录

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
