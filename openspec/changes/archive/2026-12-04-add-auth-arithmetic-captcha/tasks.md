## 1. Core 领域模型与算术验证码服务 (`liveflow-core`)

- [x] 1.1 在 `AuthFailure.Code` 新增 `AUTH_CAPTCHA_INVALID` 错误码，并在 `AuthRequestLimiter` 新增 `checkCaptchaIssueLimit(String source)` 方法
- [x] 1.2 新增 `AuthCaptchaStore` 端口接口（支持按相对 TTL 保存题目记录与原子读取并删除消费）及 `CaptchaPurpose`（`LOGIN` / `REGISTER`）领域模型
- [x] 1.3 实现 `AuthCaptchaService`：使用 `SecureRandom` 生成两位数以内结果为正整数的加减算式，通过纯矢量 `<path>`（不含 `<text>`）渲染并编码为 `data:image/svg+xml;base64,...`，并编排取题限流、写入与一次性消费校验
- [x] 1.4 更新 `AuthService.register` 与 `AuthService.login`，接收并校验 `captchaId`（UUID）和 `captchaAnswer`（`0|[1-9][0-9]{0,2}`），固定执行顺序为字段格式校验 → 算术验证码一次性消费 → 登录/注册限流 → Argon2id 密码计算

## 2. Infrastructure Redis 存储与限流 (`liveflow-infrastructure`)

- [x] 2.1 实现 `RedisAuthCaptchaStore`：写入 `liveflow:auth:captcha:<captchaId>`（`SET NX EX`，值格式 `{purpose}:{answer}`，默认 120 秒）并以 `GETDEL` 原子消费，Redis 异常时记录依赖不可用指标并抛出 `AUTH_SERVICE_UNAVAILABLE`
- [x] 2.2 扩展 `RateLimitSettings`、`RateLimitMetrics`（新增 `CAPTCHA_ISSUE` 策略）和 `RedisAuthRequestLimiter`，复用 `fixed-window.lua` 实现 `liveflow:auth:captcha-issue:source:<ip>` 固定窗口限流（默认 60 秒 10 次）

## 3. API 安全链、控制器与配置 (`liveflow-api`)

- [x] 3.1 更新 `SecurityConfiguration` 与 `SessionSecurityFilter`，放行匿名访问 `GET /api/v1/auth/captcha`，执行来源检查且不因残留无效 Session Cookie 拒绝
- [x] 3.2 更新 `AuthHttpError` 将 `AUTH_CAPTCHA_INVALID` 映射为 `400 Bad Request`
- [x] 3.3 更新 `AuthController`：新增 `GET /api/v1/auth/captcha`（严格校验唯一 `purpose=login|register` 并返回不可缓存 JSON）；更新 `POST /register` 与 `POST /login` 严格解析 `captchaId`、`captchaAnswer` 必填字符串字段并透传至 `AuthService`
- [x] 3.4 更新 `application.yaml`，新增 `liveflow.auth.captcha.ttl-seconds`（默认 120）及 `liveflow.resilience.rate-limit.captcha-issue`（默认 `window-seconds: 60`、`max-attempts: 10`，支持环境变量覆盖）并在启动期校验参数为正值

## 4. Frontend Vue 认证表单接入 (`frontend`)

- [x] 4.1 更新 `frontend/src/auth/authClient.ts` 与 `useAuth.ts`，新增 `fetchCaptcha(purpose)` 并在 `login`、`register` 请求中携带 `captchaId` 和 `captchaAnswer`
- [x] 4.2 新增 `frontend/src/auth/CaptchaField.vue` 组件：通过 `<img>` 展示纯矢量 SVG、提供手动刷新与纯数字输入，并做好在途请求去重，避免单次动作并发重复取题
- [x] 4.3 将 `CaptchaField.vue` 接入 `AuthView.vue`（`purpose="login"`）与 `RegisterForm.vue`（`purpose="register"`），在提交返回 `AUTH_CAPTCHA_INVALID`、`AUTH_INVALID_CREDENTIALS` 或 `AUTH_USERNAME_ALREADY_EXISTS` 时自动清空输入并刷新题目，注册成功后清空密码与验证码并切回登录页加载登录题

## 5. 测试与构建验证

- [x] 5.1 补充单元测试覆盖 `AuthCaptchaService`（加减算式范围、SVG 不含 `<text>`、重放/错答一次作废、用途错配、Redis 不可用 Fail-Closed）及 `AuthService` 校验顺序（验证码失败不扣登录/注册限流配额）
- [x] 5.2 更新并运行 `AuthIntegrationTest`（直读测试 Redis DB 15 解析答案，覆盖注册/登录成功、重放拒绝、错答一次作废、用途错配、60s/10次取题限流及 Redis 不可用 503）
- [x] 5.3 执行后端 `(cd backend && ./mvnw clean verify)` 与前端 `(cd frontend && npm run build)` 确认编译、类型检查与测试全部通过
