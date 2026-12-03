# 认证凭证与 Redis 会话

[认证设计](design.md) 描述业务流程，[HTTP 契约](api.md) 定义浏览器交互。

## 单会话约束

Redis 保存每个账号唯一的当前会话，所有接入实例按同一份权威状态鉴权。最后一次成功提交的登录生效。退出和到期撤销对应会话，已经通过鉴权的在途请求仍可按原身份完成。

## 凭证格式

Session Cookie 值为 `s1.<userId>.<secret>`。`userId` 是定位记录用的正十进制整数。`secret` 为 32 字节安全随机数的无填充 Base64URL 规范编码。只有完整 Cookie 的 SHA-256 摘要校验通过后，定位字段才成为可信身份。返回给页面的 `sessionId` 是独立的 UUID，用于核对操作目标和绑定 CSRF、房间票据。

## Redis 数据结构

键为 `liveflow:auth:session:v3:{userId}`，值为 Hash。整个键按 `expiresAtMs` 设置绝对过期。首发后的固定有效期为 7 天。

| 字段 | 含义 |
| --- | --- |
| `sessionId` | 当前会话 UUID |
| `credentialHash` | 完整 Cookie 的 SHA-256 小写十六进制摘要 |
| `expiresAtMs` | 绝对截止时间，Unix 毫秒 |
| `csrfToken` | 当前会话的随机同步器令牌 |

匿名预会话使用 `liveflow:auth:csrf-pre:<凭证摘要>` 定位独立 Redis 字符串键。Cookie 值为 `p1.<secret>`，秘密同样为 32 字节随机值的 Base64URL 编码。记录编码为 `expiresAtMs:csrfToken`，创建时一次性写入固定 15 分钟绝对期限。

## 原子操作与失败处理

| 操作 | 语义 |
| --- | --- |
| 登录 | 先条件消费已验证的匿名预会话，再用 Lua 写入含令牌的认证记录并设置绝对过期，确认提交后才交付 Cookie。 |
| HTTP 鉴权 | 一次读取当前记录，检查期限并恒定时间比较摘要。鉴权和页面恢复不写回，也不续期。 |
| 退出 | 在 Redis 原子核对目标会话及凭证摘要后删除。迟到退出保留接任会话，退出响应不修改浏览器 Cookie。 |
| Ticket 和长连接复查 | 依据已绑定的账号和会话标识检查 Redis 当前会话。 |
| 存储失败 | 受保护接口拒绝放行，结果不明的认证写入返回 `503`。 |

当前发布与回滚见 [CSRF 同步器令牌方案](csrf-synchronizer-token.md#切换与验收)。
