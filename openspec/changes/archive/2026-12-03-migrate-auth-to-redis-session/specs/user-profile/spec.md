## MODIFIED Requirements

### Requirement: 资料身份、请求校验与故障响应

系统 MUST 为两个接口验证当前 Session Cookie 和页面会话标识，并为保存请求验证 CSRF。接口 MUST 使用约定的错误结构区分身份、CSRF、认证依赖和资料存储失败。

#### Scenario: 旧会话提交保存

- **WHEN** 旧会话已被新登录替换，且设备携带该旧会话的 Session Cookie 提交资料
- **THEN** 接口返回 `401`，资料保持原值

#### Scenario: 保存缺少有效 CSRF

- **WHEN** 当前会话有效但保存请求缺少有效 CSRF 请求头或 Cookie
- **THEN** 接口返回 `403 AUTH_CSRF_INVALID`，资料保持原值

#### Scenario: 资料存储暂不可用

- **WHEN** 当前会话有效，但系统无法完成资料的读取或保存
- **THEN** 接口返回 `503 PROFILE_SERVICE_UNAVAILABLE`，客户端按错误处理该操作

#### Scenario: 旧标签页携带新会话保存资料

- **WHEN** 页面提交保存所绑定的会话已变化，浏览器携带新会话的有效 Cookie 和 CSRF
- **THEN** 返回 `409 AUTH_SESSION_CHANGED`，新会话所属账号的资料保持原值
