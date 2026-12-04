## Context

详见 `proposal.md` 的背景动机。LiveFlow 后端分为 `liveflow-core`、`liveflow-infrastructure`、`liveflow-api` 三层，采用多实例对等部署，共享 MySQL 与业务 Redis；认证安全链由 `SecurityConfiguration` 与 `SessionSecurityFilter` 统一编排，限流复用 `fixed-window.lua`，前端为原生 Vue 3（无额外 UI 框架）。本变更在不引入第三方外部依赖的前提下，为注册与登录入口前置一道完全离线的算术计算验证门禁。

## Goals / Non-Goals

**Goals:**
- 在 `liveflow-core` 中抽象 `AuthCaptchaStore` 端口和 `AuthCaptchaService`，实现离线算术出题、纯矢量 SVG 渲染及校验编排。
- 在 `liveflow-infrastructure` 中基于现有业务 Redis 实现 `RedisAuthCaptchaStore`（`SET NX EX 120` + `GETDEL` 原子一次消费）和取题固定窗口限流（60s / 10 次）。
- 在 `liveflow-api` 中放行并暴露 `GET /api/v1/auth/captcha?purpose=login|register`，并在 `POST /register`、`POST /login` 中固定校验顺序：`Origin/CSRF -> 字段格式 -> 算术验证码 -> 限流 -> Argon2id`。
- 在 Vue 登录与注册表单中集成轻量 `CaptchaField.vue` 组件，支持手动刷新、提交失败自动刷新及并发取题去重。

**Non-Goals:**
- 不引入第三方人机验证（如 Turnstile / hCaptcha）或客户端 PoW。
- 不实现 Argon2id 进程内 `Semaphore` 并发舱壁、不调整登录限流维度、不修改登出清 Cookie 行为。
- 不提供可在生产环境关闭验证码的全局开关。

## Decisions

### 1. 纯矢量 `<path>` SVG 渲染（替代 Java2D PNG）
- **决策**：在 `liveflow-core` 中内置 `0–9`、`+`、`-`、`=`、`?` 共 14 个字符的矢量 `<path d="...">` 坐标，结合 `SecureRandom` 叠加轻微位置抖动、`-12° ~ +12°` 旋转与背景贝塞尔干扰线，输出 `data:image/svg+xml;base64,...`。前端统一使用 `<img :src="image" />` 渲染。
- **理由**：零操作系统字体依赖，在 macOS 与精简无头 Linux 容器中表现 100% 一致；微秒级 CPU 开销；不输出明文 `<text>` 防止正则直接提取算式；`<img>` 沙箱天然隔离脚本风险。
- **备选方案**：Java2D `BufferedImage` PNG（存在无头 Linux 容器缺字体风险且 CPU/内存开销更高）；明文算式文本（易被脚本直接解析）。

### 2. Redis `SET NX EX 120` + `GETDEL` 原子一次消费
- **决策**：题目以 `liveflow:auth:captcha:<captchaId>` 存入共享业务 Redis，值编码为 `{purpose}:{answer}`，TTL 固定 120 秒（相对时长，避免跨主机时钟偏差）。校验时直接执行单条 `GETDEL`，返回后在应用层比对 `purpose` 与 `answer`。
- **理由**：算术答案空间仅约 98 个正整数，若允许同一 `captchaId` 多次重试，脚本可在 100 次内必破；`GETDEL` 保证无论答对、答错还是用途错配，题目均原子作废；同时天然支持三实例对等部署跨实例取题与提交。
- **备选方案**：答错保留原题允许重试（存在枚举破解漏洞）；无状态对称加密密文发前端（仍需 Redis 防重放，复杂度反而更高）。

### 3. 校验顺序：字段校验 → 算术验证码 → 限流 → Argon2id
- **决策**：在 `AuthService.register` 与 `AuthService.login` 中，格式校验通过后立即执行 `captchaService.verify(purpose, captchaId, captchaAnswer)`，通过后再执行 `limits.check*Limit(...)` 与 Argon2id 计算。
- **理由**：未通过算术验证的恶意请求在进入限流前即被拒绝，既保护 Argon2id，也避免无验证请求白白消耗登录/注册限流配额。
- **配套防刷**：为 `GET /api/v1/auth/captcha` 增加独立 IP 固定窗口限流（复用 `fixed-window.lua`，`liveflow:auth:captcha-issue:source:<ip>`，默认 60 秒 10 次，`policy=captcha_issue`），防止攻击者狂刷取题接口灌满 Redis。

### 4. 无生产关闭开关的测试策略
- **决策**：不暴露 `captcha.enabled=false` 配置开关，防止误配置导致线上门禁失效。
- **测试方案**：单元测试通过 mock/stub `AuthCaptchaStore` 验证各分支；集成测试（`AuthIntegrationTest`）已直连测试 Redis DB 15，直接按 `captchaId` 从 Redis DB 15 读取 `{purpose}:{answer}` 解析正确答案，真实验证端到端全链路。

### 5. 前端防重复取题设计
- **决策**：抽取 `frontend/src/auth/CaptchaField.vue`，内部维护 `loading` / 在途 Promise 去重，确保组件挂载、登录/注册切换及失败刷新时单次动作只发 1 次 `GET /api/v1/auth/captcha`；前端密码不一致等本地校验失败时不发请求也不重刷题目。

## Risks / Trade-offs

- **[抗 OCR 能力有限]** 离线算术矢量图无法抵御接入 OCR 或多模态模型的定向高级攻击 → 缓解：通过 `AuthCaptchaStore` / `AuthCaptchaService` 端口隔离实现，后续公网升级时可平滑替换为第三方无感验证或 PoW，无需改动上层认证编排。
- **[NAT 共享 IP 触发 60s/10次 取题限流]** 同一出口 IP 下多人同时登录可能触发取题 429 → 缓解：通过环境变量 `LIVEFLOW_CAPTCHA_ISSUE_WINDOW_SECONDS` 与 `LIVEFLOW_CAPTCHA_ISSUE_MAX_ATTEMPTS` 支持按部署环境热调，且前端严格去重避免无效取题。
- **[契约破坏性变更]** `/register` 与 `/login` 新增必填字段，旧版前端直接提交会报 `400 INVALID_REQUEST` → 缓解：与前后端同步发布，遵循现有认证契约成对切换约定。

## Migration Plan

1. 后端与前端成对发布，无需数据库表结构变更或 Flyway 迁移，也无需清理现有 Redis 会话或限流键。
2. 如需回滚，成对回退前后端制品即可；已写入 Redis 的 `liveflow:auth:captcha:*` 与 `liveflow:auth:captcha-issue:*` 键将在 60~120 秒内自然过期。
