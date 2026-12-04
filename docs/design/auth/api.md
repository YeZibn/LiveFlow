# 账号注册与登录认证 HTTP 接口

模块范围与主流程见 [登录认证设计](design.md#端到端流程)。凭证格式和会话转换见 [凭证与 Redis 会话](session.md)。

## 公共约定

路由前缀为 `/api/v1/auth`。有请求体的接口使用 JSON 和 UTF-8。成功响应直接返回业务对象，`204` 为空。用户 ID 使用十进制字符串，会话 ID 使用 UUID，时间使用 UTC ISO 8601。

受保护业务请求以 Session Cookie 认证，使用 `X-Session-Id` 提交页面固定的会话 ID。写请求还需 `X-CSRF-TOKEN`。页面恢复入口 `/me` 可省略会话头。 [校验顺序](security.md#http-接口与校验顺序)

## 路由

| 方法与路径 | 输入 | 成功响应 |
| --- | --- | --- |
| `GET /csrf?scope=pre-auth` | 可选匿名预会话 Cookie | `200`，匿名令牌 JSON，新建时设置匿名 Cookie |
| `GET /csrf?scope=session` | 当前 Session Cookie、`X-Session-Id` | `200`，认证态令牌 JSON |
| `GET /captcha?purpose=login\|register` | 必填用途枚举 `purpose` | `200`，算术验证码摘要（纯矢量 SVG Data URL） |
| `POST /register` | 账号密码、算术验证码、匿名 CSRF | `201`，账号摘要 |
| `POST /login` | 账号密码、算术验证码、匿名 CSRF | `200`，会话摘要、Session Cookie，清除匿名 Cookie |
| `POST /logout` | Cookie、会话头、目标 `sessionId`、认证态 CSRF | `204`，定向撤销 |
| `GET /me` | Session Cookie | `200`，会话摘要 |

## 接口详情

### 初始化 CSRF

`scope` 必填且只能出现一次。两个用途均返回不可缓存的 `200` 和 JSON `{"token":"<CSRF Token>"}`。登录前用 `pre-auth` 初始化，匿名预会话创建起固定有效 15 分钟。登录成功或重载后通过 `session` 获取当前认证会话的原令牌。复用不改变会话期限。

### 获取算术验证码

> 状态：已确认（目标方案，待代码实现）。

`GET /api/v1/auth/captcha` 公开匿名访问，不要求登录 Cookie，也不因浏览器残留旧 Cookie 提前拒绝。查询参数 `purpose` 必填且只能出现一次，允许值为 `login` 或 `register`；出现额外参数、缺失或非法值时返回 `400 INVALID_REQUEST`。

取题按可信来源 IP 使用独立 Redis 固定窗口限流，默认 60 秒最多 10 次，超限返回 `429 AUTH_RATE_LIMITED` 和整数秒 `Retry-After`。通过后生成 120 秒有效的加减算术题（纯矢量 `<path>` SVG，不含明文 `<text>`），返回不可缓存的 `200` 和以下 JSON。 [算术计算验证](security.md#算术计算验证) · [限流配置](../resilience/deployment-and-operations.md#配置)

```json
{
  "captchaId": "8f2c4e2a-9c5d-4b11-8e62-7d8f12c9b3a1",
  "image": "data:image/svg+xml;base64,PHN2ZyB4bWxucz0i...",
  "expiresAt": "2026-12-04T03:45:00.000Z"
}
```

### 注册

`POST /api/v1/auth/register` 携带 `X-CSRF-TOKEN` 请求头。请求体包含 `username`、`password`、`captchaId` 和 `captchaAnswer` 四个必填字符串字段。字段缺失、值为 `null`、字段类型错误或出现额外字段时返回 `400 INVALID_REQUEST`。密码确认和显示切换由前端表单处理，服务端按下方规则校验提交的密码。

```json
{
  "username": "Alice",
  "password": "LiveFlow!26",
  "captchaId": "8f2c4e2a-9c5d-4b11-8e62-7d8f12c9b3a1",
  "captchaAnswer": "41"
}
```

服务端在字段校验通过后，先执行 `purpose=register` 的算术验证码一次性消费校验（失败返回 `400 AUTH_CAPTCHA_INVALID`，不扣注册额度），再按可信来源 IP 使用独立 Redis 固定窗口限流（初始配置为 10 分钟最多 10 次，超限返回 `429 AUTH_RATE_LIMITED` 和整数秒 `Retry-After`），随后计算 Argon2id 密码哈希。

账号写入提交后，返回 `201 Created`、`Cache-Control: no-store` 和 `CurrentUserResponse`。前端清空密码与验证码，切回登录页并预填原样账号名。重复注册的响应见 [错误响应](#错误响应)。

### 登录

`POST /api/v1/auth/login` 携带 CSRF 请求头和以下 JSON，包含 `username`、`password`、`captchaId` 和 `captchaAnswer` 四个必填字符串字段。服务端在字段校验通过后，先执行 `purpose=login` 的算术验证码一次性消费校验（失败返回 `400 AUTH_CAPTCHA_INVALID`，不扣登录额度），再按账号与来源 IP 共同裁决登录额度，任一超限即返回整数秒 `Retry-After`。账号查询及账号维度限流按 `username` 的原始拼写执行，`Alice` 和 `alice` 分别匹配。密码验证通过且 Redis 确认会话替换后，返回 `200`、会话摘要和新的 Session Cookie。账号或密码错误统一返回 `AUTH_INVALID_CREDENTIALS`。 [限流接口](../resilience/api.md#超限响应)

```json
{
  "username": "Alice",
  "password": "<用户输入的密码>",
  "captchaId": "8f2c4e2a-9c5d-4b11-8e62-7d8f12c9b3a1",
  "captchaAnswer": "41"
}
```

### 退出

`POST /api/v1/auth/logout` 携带 Session Cookie、`X-Session-Id` 和认证态 CSRF。JSON 请求体为 `{"sessionId":"4e28b81c-56ae-4f34-b775-fecb71f437b2"}`，目标须与请求头及已认证的会话相同。确认撤销后返回 `204`，退出响应不设置或清除 Cookie。目标会话不同时返回 `409 AUTH_SESSION_CHANGED`。 [会话退出规则](session.md#原子操作与失败处理)

### 当前用户

`GET /api/v1/auth/me` 根据 Session Cookie 建立页面身份，并返回 `200` 和会话摘要。请求无正文。前端以此入口重新打开页面或确认当前身份。

## 请求字段

| DTO | 字段 | 类型 | 校验 |
| --- | --- | --- | --- |
| `RegisterRequest`、`LoginRequest` | `username` | string | 必填，原样匹配 `[A-Za-z0-9][A-Za-z0-9_]{2,31}`，严格区分大小写 |
| `RegisterRequest`、`LoginRequest` | `captchaId` | string | 必填，UUID，对应 `/captcha` 签发的题目标识 |
| `RegisterRequest`、`LoginRequest` | `captchaAnswer` | string | 必填，纯十进制数字字符串，匹配 `0\|[1-9][0-9]{0,2}` |
| `RegisterRequest` | `password` | string | 必填，10–25 个可见 ASCII 字符，至少包含一个大写字母、小写字母、数字和符号，按原值写入密码哈希流程 |
| `LoginRequest` | `password` | string | 必填且非空，最多 256 个 UTF-8 字节，按原值验证 |
| `LogoutRequest` | `sessionId` | string | 必填，UUID。指明页面正在操作的会话，凭证仍由 Cookie 提供 |

注册密码允许的字符范围为 ASCII `0x21–0x7E`。符号指此范围内除英文字母和数字以外的标点字符，包括 `!`、`@`、`#` 和 `_`。客户端与服务端按相同字符范围校验。

## 响应字段

| 响应 | 字段 | 含义 |
| --- | --- | --- |
| 账号摘要 | `userId`、`username` | 用户 ID 字符串及原样登录名 |
| 会话摘要 | `userId`、`username`、`sessionId`、`sessionExpiresAt` | 账号身份、非秘密会话标识及绝对截止时间 |
| 算术验证码摘要 | `captchaId`、`image`、`expiresAt` | 题目 UUID、`data:image/svg+xml;base64,...` 矢量图及绝对截止时间 |

登录、注册、`/me`、`/captcha` 和 CSRF 签发返回 `Cache-Control: no-store`。

## Cookie 与 CSRF

| 生产 Cookie | 用途 |
| --- | --- |
| `__Host-lf_session` | HttpOnly 会话凭证，期限不超过会话截止时间 |
| `__Host-lf_pre` | HttpOnly 匿名预会话 |

两种 Cookie 均使用 `Secure`、`SameSite=Lax`、`Path=/` 并省略 `Domain`。显式启用的本地回环 HTTP 去掉 `__Host-` 前缀。Vue 从 JSON 取得令牌，只保存在当前标签页内存，通过 `X-CSRF-TOKEN` 发送。 [认证校验](security.md#http-接口与校验顺序)

## 错误响应

错误正文为 `{code, message}`。客户端通过 `code` 判定恢复动作。

| HTTP | 错误码 | 含义 |
| --- | --- | --- |
| `400` | `INVALID_REQUEST` | 输入不合法，或必需的页面会话头缺失、格式不合法 |
| `400` | `AUTH_CAPTCHA_INVALID` | 算术验证码缺失、已过期、已消费、用途不匹配或计算结果错误 |
| `401` | `AUTH_REQUIRED`、`AUTH_SESSION_INACTIVE` | 会话凭证缺失、无效、到期或已撤销 |
| `401` | `AUTH_INVALID_CREDENTIALS` | 账号或密码错误 |
| `403` | `AUTH_CSRF_INVALID` | 来源或 CSRF 校验失败 |
| `409` | `AUTH_SESSION_CHANGED` | 页面操作目标与认证会话不同，重新载入身份，不自动重发操作 |
| `409` | `AUTH_USERNAME_ALREADY_EXISTS` | 账号名已注册 |
| `429` | `AUTH_RATE_LIMITED` | 超出算术验证码取题、登录、注册或匿名预会话新建限流，返回 `Retry-After` |
| `503` | `AUTH_SERVICE_UNAVAILABLE` | 无法确认认证状态或会话写入结果 |
