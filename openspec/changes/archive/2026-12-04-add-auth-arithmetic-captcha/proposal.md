## Why

当前 `POST /api/v1/auth/register` 与 `POST /api/v1/auth/login` 仅依赖字段校验和固定窗口限流，多 IP 自动化脚本可以无成本穿透至限流计数与高内存消耗的 Argon2id 密码计算，带来批量注册、撞库锁号及拖垮同进程弹幕服务的风险。在不引入外部验证服务依赖的前提下，需要在注册与登录入口前置一道完全离线、自托管的算术计算验证门禁。

## What Changes

- 新增公开匿名接口 `GET /api/v1/auth/captcha?purpose=login|register`，按可信来源 IP 限流（默认 60 秒最多 10 次），生成 120 秒有效的加减算术题并以不含明文 `<text>` 的纯矢量 SVG Data URL 返回。
- **BREAKING**：`POST /api/v1/auth/register` 与 `POST /api/v1/auth/login` 请求体新增必填字符串字段 `captchaId`（UUID）与 `captchaAnswer`（纯十进制数字字符串）；未携带或格式不合法返回 `400 INVALID_REQUEST`。
- 注册与登录在字段校验通过后、限流裁决与 Argon2id 计算前，强制执行算术验证码一次性消费校验（Redis `GETDEL`）；缺失、过期、已消费、用途不匹配或计算错误统一返回 `400 AUTH_CAPTCHA_INVALID` 且不消耗登录或注册限流配额。
- Vue 登录页与注册表单接入算术验证码组件（`<img :src="...">` 展示、手动刷新、提交失败自动清空并刷新，且避免单次用户动作并发重复取题）。
- 本次不包含 Argon2id 并发舱壁、登录限流维度调整及登出清理 Cookie 改动。

## Capabilities

### New Capabilities

### Modified Capabilities
- `user-auth`: 新增离线算术验证码取题接口与限流、在注册与登录入口强制执行一次性算术验证码校验、新增 `AUTH_CAPTCHA_INVALID` 错误码，并同步更新 Vue 登录与注册表单交互要求。

## Impact

- **Backend (`liveflow-core`)**：新增 `AuthCaptchaStore` 端口与 `AuthCaptchaService`（算式生成、纯矢量 `<path>` SVG 渲染、校验编排）；扩展 `AuthFailure.Code`（`AUTH_CAPTCHA_INVALID`）与 `AuthRequestLimiter`（`checkCaptchaIssueLimit`）；更新 `AuthService.register` / `login` 校验流程。
- **Backend (`liveflow-infrastructure`)**：新增 `RedisAuthCaptchaStore`（`SET NX EX` 写入、`GETDEL` 原子一次消费）；扩展 `RedisAuthRequestLimiter`、`RateLimitSettings` 与 `RateLimitMetrics`（`captcha_issue` 策略）。
- **Backend (`liveflow-api`)**：`SecurityConfiguration` 与 `SessionSecurityFilter` 放行 `GET /api/v1/auth/captcha` 并执行来源检查；`AuthController` 新增 `/captcha` 端点并更新 `/register`、`/login` 入参解析；`AuthHttpError` 映射 `AUTH_CAPTCHA_INVALID -> 400`；更新 `application.yaml` 配置与认证单元/集成测试。
- **Frontend (`frontend/src/auth/`)**：更新 `authClient.ts`、`AuthView.vue`、`RegisterForm.vue` 并新增 `CaptchaField.vue` 组件。
- **Docs**：已同步更新 `docs/design/auth/` 与 `docs/design/resilience/` 相关设计文档。
