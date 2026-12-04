# 会话绑定 CSRF 安全设计

认证主线见 [登录认证设计](design.md#端到端流程)，发布与验收见 [同步器令牌改造](csrf-synchronizer-token.md)。

## 目标与信任边界

LiveFlow 通过同步器令牌保护同源浏览器写请求。Cookie 确认匿名或认证会话，前端主动提交会话令牌。旧页面的操作目标通过 `X-Session-Id` 单独核对。生产使用 HTTPS，业务前端和 API 使用同一 Origin。 [OWASP 同步器令牌模式](https://cheatsheetseries.owasp.org/cheatsheets/Cross-Site_Request_Forgery_Prevention_Cheat_Sheet.html#synchronizer-token-pattern)

## 凭证与生命周期

Redis 为每个匿名及认证会话保存独立的 32 字节随机 CSRF 令牌。Vue 从不可缓存的 JSON 响应获取令牌，只保存在当前页面内存。匿名令牌随 15 分钟预会话到期或成功登录消耗。认证令牌随会话撤销、接管或 7 天绝对到期失效。 [存储字段](session.md#redis-数据结构) · [Cookie 契约](api.md#cookie-与-csrf)

## HTTP 接口与校验顺序

来源检查在写请求和令牌获取前执行。存在 `Origin` 时要求匹配受信任的完整来源。缺少时检查 `Referer` 的 Origin。来源明确不匹配或为 `null` 时拒绝。缺少两个来源头时，仍执行适用的凭证与令牌校验。 [OWASP 来源检查](https://cheatsheetseries.owasp.org/cheatsheets/Cross-Site_Request_Forgery_Prevention_Cheat_Sheet.html#using-standard-headers-to-verify-origin)

- `scope=pre-auth` 获取时复用有效匿名会话，或在来源额度允许时建立新会话。`GET /api/v1/auth/captcha` 同样执行来源检查并允许匿名访问，不因浏览器残留旧 Session Cookie 提前拒绝。注册和登录从已确认的匿名记录取得预期令牌，校验成功后依次进入字段格式校验、算术验证码一次性消费、限流裁决和 Argon2id 密码计算。
- `scope=session` 获取时验证 Session Cookie 与页面目标，只读返回当前令牌。业务写请求及退出先认证当前会话、核对 `X-Session-Id`，再用恒定时间比较唯一的 `X-CSRF-TOKEN` 和已确认的服务端令牌。校验发生在 MVC 或异步侧效应开始前。

## 恢复与并发

Vue 用同源 Web Lock 协调匿名初始化及提交、登录和退出。认证态令牌可以在多个标签页读取，一个页面合并同会话的并发获取。会话变化时丢弃旧的在途结果并重新读取身份及令牌。CSRF 校验失败后可补领，原操作由用户决定是否再次提交。

## 算术计算验证

> 状态：已确认（目标方案，待代码实现）。

为防止多 IP 自动化脚本无成本穿透至登录/注册限流计数与 Argon2id 密码计算，注册与登录入口每次提交均强制校验离线算术验证码，不依赖外部验证服务。

- **出题与渲染**：使用 `SecureRandom` 生成两位数以内的加减算式（加法 `a, b ∈ [1, 49]`；减法 `a ∈ [10, 89], b ∈ [1, a - 1]`，结果恒为正整数）。后端使用内置的 `0–9`、`+`、`-`、`=`、`?` 纯矢量 `<path>` 坐标渲染 SVG，严禁输出明文 `<text>`，叠加随机位置抖动、微旋转（`-12°` 至 `+12°`）与干扰线后编码为 `data:image/svg+xml;base64,...`。前端通过 `<img>` 展示以利用浏览器图片沙箱隔离脚本风险，同时避免无头 Linux 容器缺少系统字体。
- **一次性消费与三实例共享**：题目以 `liveflow:auth:captcha:<captchaId>` 存入共享业务 Redis，值为 `{purpose}:{answer}`，相对过期时间固定 **120 秒**（`SET NX EX 120`）。校验时以单条 `GETDEL` 原子读取并删除：无论答对、答错还是 `purpose` 不匹配，题目均立即作废，防止针对有限答案空间枚举猜解或一解多用重放。三实例对等部署下跨实例取题与提交天然一致。
- **防刷与 Fail-Closed**：取题接口按可信来源 IP 执行独立固定窗口限流（默认 60 秒最多 10 次），防止狂刷取题灌满 Redis。Redis 读写不可用时按 Fail-Closed 返回 `503 AUTH_SERVICE_UNAVAILABLE`。
- **测试边界**：不提供可在生产环境关闭校验的全局开关，避免误配置削弱防线；单元测试通过 `AuthCaptchaStore` 端口桩验证，集成测试直接读取测试 Redis（DB 15）中的答案完成端到端校验。
- **已知边界与后续演进**：离线算术验证面向低成本自动化脚本与无脑并发穿透，不抗接入 OCR 或多模态模型的定向攻击，也不替代进程内并发舱壁；后续上线公网遇到高级攻击或登录洪峰时，可在 `AuthCaptchaService` / `AuthCaptchaStore` 边界替换为无感验证并补齐 Argon2id 并发舱壁。

## 生产配置与切换

生产通过 `LIVEFLOW_CSRF_ALLOWED_ORIGINS` 设置完整 HTTPS Origin。匿名新建使用 `LIVEFLOW_ANONYMOUS_SESSION_WINDOW_SECONDS` 和 `LIVEFLOW_ANONYMOUS_SESSION_MAX_CREATES`，当前默认每个可信来源每 60 秒 30 次。配置更改需保持所有接入实例一致。前后端必须一起切换。旧凭证隔离、旧版 HMAC 配置及回滚边界见 [发布验收](csrf-synchronizer-token.md#切换与验收)。
