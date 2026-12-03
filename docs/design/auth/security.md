# 会话绑定 CSRF 安全设计

认证主线见 [登录认证设计](design.md#端到端流程)，发布与验收见 [同步器令牌改造](csrf-synchronizer-token.md)。

## 目标与信任边界

LiveFlow 通过同步器令牌保护同源浏览器写请求。Cookie 确认匿名或认证会话，前端主动提交会话令牌。旧页面的操作目标通过 `X-Session-Id` 单独核对。生产使用 HTTPS，业务前端和 API 使用同一 Origin。 [OWASP 同步器令牌模式](https://cheatsheetseries.owasp.org/cheatsheets/Cross-Site_Request_Forgery_Prevention_Cheat_Sheet.html#synchronizer-token-pattern)

## 凭证与生命周期

Redis 为每个匿名及认证会话保存独立的 32 字节随机 CSRF 令牌。Vue 从不可缓存的 JSON 响应获取令牌，只保存在当前页面内存。匿名令牌随 15 分钟预会话到期或成功登录消耗。认证令牌随会话撤销、接管或 7 天绝对到期失效。 [存储字段](session.md#redis-数据结构) · [Cookie 契约](api.md#cookie-与-csrf)

## HTTP 接口与校验顺序

来源检查在写请求和令牌获取前执行。存在 `Origin` 时要求匹配受信任的完整来源。缺少时检查 `Referer` 的 Origin。来源明确不匹配或为 `null` 时拒绝。缺少两个来源头时，仍执行适用的凭证与令牌校验。 [OWASP 来源检查](https://cheatsheetseries.owasp.org/cheatsheets/Cross-Site_Request_Forgery_Prevention_Cheat_Sheet.html#using-standard-headers-to-verify-origin)

- `scope=pre-auth` 获取时复用有效匿名会话，或在来源额度允许时建立新会话。注册和登录从已确认的匿名记录取得预期令牌，校验成功后才进入业务。
- `scope=session` 获取时验证 Session Cookie 与页面目标，只读返回当前令牌。业务写请求及退出先认证当前会话、核对 `X-Session-Id`，再用恒定时间比较唯一的 `X-CSRF-TOKEN` 和已确认的服务端令牌。校验发生在 MVC 或异步侧效应开始前。

## 恢复与并发

Vue 用同源 Web Lock 协调匿名初始化及提交、登录和退出。认证态令牌可以在多个标签页读取，一个页面合并同会话的并发获取。会话变化时丢弃旧的在途结果并重新读取身份及令牌。CSRF 校验失败后可补领，原操作由用户决定是否再次提交。

## 生产配置与切换

生产通过 `LIVEFLOW_CSRF_ALLOWED_ORIGINS` 设置完整 HTTPS Origin。匿名新建使用 `LIVEFLOW_ANONYMOUS_SESSION_WINDOW_SECONDS` 和 `LIVEFLOW_ANONYMOUS_SESSION_MAX_CREATES`，当前默认每个可信来源每 60 秒 30 次。配置更改需保持所有接入实例一致。前后端必须一起切换。旧凭证隔离、旧版 HMAC 配置及回滚边界见 [发布验收](csrf-synchronizer-token.md#切换与验收)。
