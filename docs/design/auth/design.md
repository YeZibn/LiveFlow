# 认证模块设计

**当前状态**　账号模型、用户名规则、Argon2id 密码存储与核对已实现。已通过 MySQL 8.4.13 集成测试，并验证打包后的 API 在默认配置和 `mysql` profile 下均可启动。

账号阶段提供两个后端用例，供后续注册流程创建账号、登录流程核对凭证。本阶段通过核心用例和 MySQL 集成验证。HTTP 注册、验证码、限流和会话端点随各自变更接入。

## 账号与密码规则

| 输入 | 规则 |
| --- | --- |
| 用户名 | 复刻旧版 `[A-Za-z0-9][A-Za-z0-9_]{2,31}`，即 3–32 个 ASCII 字符，首字符为字母或数字。原样校验、存储和查询。 |
| 创建账号时的新密码 | 10–25 个 ASCII 可见字符，范围为 `0x21–0x7E`，且至少包含一个大写字母、小写字母、数字和标点。 |
| 凭证核对时的密码 | 非空，UTF-8 编码后最多 256 字节。按原样执行哈希比对。新密码复杂度只在创建时执行。 |

`Alice_01` 和 `alice_01` 是两个账号，可以各自创建。第二次创建原样同名的 `Alice_01` 返回重名结果。带首尾空白的用户名按格式错误处理。规则以[旧版认证规格](https://github.com/YeZibn/LiveFlow/blob/037054a/openspec/specs/user-auth/spec.md)及[旧版实现](https://github.com/YeZibn/LiveFlow/blob/037054a/backend/liveflow-core/src/main/java/com/liveflow/core/auth/service/AuthService.java)为基线。

## 对象与模块职责

| 模块和建议包 | 组件 | 职责 |
| --- | --- | --- |
| `core.auth.account` | `Username`、`UserAccount` | `Username` 保证账号名合法并保留原始拼写。不可变的 `UserAccount` 表达业务身份，只带账号 ID 和用户名。 |
| `core.auth.account` | `PasswordPolicy`、`AccountService` | 密码规则集中定义。账号服务编排创建账号和凭证核对，返回账号摘要或失败结果。 |
| `core.auth.account` | `UserRepository`、`PasswordHasher` | 仓储提供插入账号和按原样用户名读取凭证两项能力。哈希接口提供编码与验证。凭证查询结果仅在账号用例内部使用，打印时隐藏哈希。 |
| `infrastructure.auth.account` | `UserRepositoryImpl`、`UserMapper` | 仓储实现负责数据转换和错误映射；Mapper 执行 SQL、映射数据并回填主键。 |
| `infrastructure.auth.account` | `Argon2idPasswordHasher` | 实现 `PasswordHasher`，复用 Spring Security 的 Argon2 实现。Bouncy Castle 库由基础设施模块引入。 |
| `infrastructure` 资源目录 | `db/migration/` | 管理 `users` 建表迁移。 |
| `api` | 应用装配 | 接入启用 MySQL 的运行配置及账号用例装配。后续由注册、登录 Controller 调用账号用例。 |

依赖沿用[后端架构](../architecture.md)。账号规则在 `core`，MyBatis、数据库异常和 Spring Security Crypto 具体类型留在 `infrastructure`。领域对象与持久化对象可以分别测试。

认证业务按 `account`、`session`、`captcha` 等划分，核心层再按 `model`、`service`、`persistence` 和 `exception` 等职责组织。核心层的 `UserRepository`、`SessionRepository`、`CaptchaRepository` 由基础设施层的对应 `RepositoryImpl` 实现；其中 `UserMapper` 执行 SQL，`SessionRedis` 和 `CaptchaRedis` 执行 Redis 命令。会话替换、撤销仍各通过一次 Lua 调用执行，验证码仍使用 GETDEL 一次消费。API 层按 `config`、`controller`、`dto`、`exception`、`filter` 组织。

## 创建账号与核对凭证

1. **创建账号。** 账号用例检查用户名和新密码规则。校验通过后编码密码，随后执行一次数据库插入。在数据库事务外完成密码编码，缩短数据库操作时间。唯一索引裁决同名并发，写入成功后只返回账号 ID 和原样用户名。明确命中用户名唯一约束时才报告重名，连接或其他写入故障由存储错误路径处理。
2. **核对凭证。** 先验证输入边界，再用原样用户名查找账号和密码哈希。找到时用已存哈希校验。找不到时使用预先生成的占位哈希执行一次等价的哈希比对。账号不存在与密码错误返回同一种凭证失败结果。存储故障单独传播，避免把连接故障解释成密码错误。
3. **密码持久化。** 沿用旧版 Argon2id 参数，盐 16 字节、输出 32 字节、并行度 1、内存 19,456 KiB、迭代 2 次。每次编码使用独立随机盐，存储包含算法、成本参数和盐的完整编码串。原始密码只在用例执行期间传给编码器或验证器。日志、账号摘要和 HTTP 响应都排除密码及哈希。 [Spring Security 密码存储](https://docs.spring.io/spring-security/reference/features/authentication/password-storage.html)

## MySQL 表与迁移

| 列 | 类型与约束 | 含义 |
| --- | --- | --- |
| `id` | `BIGINT NOT NULL AUTO_INCREMENT`，主键 | 稳定账号身份。 |
| `username` | `VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL`，唯一索引 `uk_users_username` | 按原始 ASCII 拼写判断唯一性和查询等值。应用校验会拒绝空白。 |
| `password_hash` | `VARCHAR(255) NOT NULL` | 完整的 Argon2id 编码串。 |
| `created_at`、`updated_at` | `DATETIME(3) NOT NULL` | 插入时由数据库写入 UTC 毫秒时间，两列初始值相同。 |

首份迁移 [V1__create_users.sql](../../../backend/liveflow-infrastructure/src/main/resources/db/migration/V1__create_users.sql) 直接建立 `ascii_bin` 列和唯一索引。单次插入通过生成键取回账号 ID。启用 `mysql` profile 时装配 MySQL、Flyway 和账号用例，默认配置可独立启动。联调命令见 [README](../../../README.md#账号持久化联调)。 [MySQL 大小写比较](https://dev.mysql.com/doc/refman/8.4/en/case-sensitivity.html)

## 验收

| 场景 | 通过条件 |
| --- | --- |
| 用户名边界 | 2 个和 33 个字符被拒绝，3 个和 32 个字符有效。前置下划线、空白和非 ASCII 字符被拒绝。 |
| 密码边界 | 校验 9、10、25、26 个字符以及空格、非 ASCII 和缺少任意一类字符。创建规则与凭证核对的输入上限分别验证。 |
| Argon2id | 同一原始密码编码两次得到不同结果，编码串标明 `argon2id` 且参数符合设计。正确密码通过，错误密码失败。 |
| 大小写与并发 | 在实际 MySQL 中创建 `Alice_01` 和 `alice_01`，查询各自凭证。并发创建同一原样用户名时只有一条记录和一个成功结果。 |
| 凭证失败与存储故障 | 不存在的账号与错误密码返回同一种凭证失败，前者执行一次占位哈希校验。存储异常走依赖故障路径，账号摘要和日志不包含敏感字段。 |
| 迁移与启动 | 空库能应用迁移，重复启动不重建用户表。无 MySQL 时，现有默认配置仍能启动并返回健康状态。 |

## 登录前请求与认证态 CSRF

登录前不创建匿名预会话，也不签发预会话 Token。浏览器调用 `POST /api/v1/auth/login` 和 `POST /api/v1/auth/register` 时必须同时使用 `Content-Type: application/json` 与 `X-Requested-By: LiveFlow`。固定请求头并非秘密；其作用是让跨源浏览器脚本先经过 CORS 预检。注册和登录均需通过算术验证码；注册后不自动登录。登录已接入账号维度限流，取题、注册及 IP 限流尚未实现。

`GET /api/v1/auth/captcha?purpose=login|register` 返回 `captchaId`、SVG 图片 data URL 和有效秒数（120 秒）。登录与注册请求均提交 `captchaId`、`captchaAnswer`；格式正确的答案提交时，通过 Redis GETDEL 一次性消费，答错及用途不匹配也会失效。格式不合法的输入不消费题目，存储故障返回 503。注册、登录需要同时启用 `mysql` 和 `redis` profile。图片只是轻量防刷门槛，不能抵御有针对性的自动识别，需要配合后续限流。

登录先校验用户名和密码输入边界，再消费验证码，随后通过 Redis Lua 申请账号登录额度，成功占额后才核对密码。默认从账号第一次获准尝试起 60 秒内最多 5 次；用户名按原始大小写计数，成功与失败都占额，成功不清零。超限返回 `429 AUTH_RATE_LIMITED` 和整数秒 `Retry-After`，Redis 状态不可用或结果无法确认时返回 `503 AUTH_SERVICE_UNAVAILABLE`。验证码校验在限流之前，因此超限时题目已被消费。阈值由 `LIVEFLOW_LOGIN_LIMIT_WINDOW_SECONDS` 与 `LIVEFLOW_LOGIN_LIMIT_MAX_ATTEMPTS` 配置，均须为正数。

跨源前端必须在 `LIVEFLOW_AUTH_ALLOWED_ORIGINS` 中按完整来源配置，例如 `https://app.example.com`，多个来源以英文逗号分隔。不允许通配符；默认不允许跨源访问，允许凭证的 CORS 响应只返回匹配的来源。不带 Origin 的请求仍可进入后续校验，因此这不是对非浏览器调用方的身份认证，也不能取代验证码和限流。反向代理需要正确保留来源和协议语义。固定请求头与严格 CORS 的组合用于浏览器 CSRF 防护，其边界参见 [OWASP CSRF 防护建议](https://cheatsheetseries.owasp.org/cheatsheets/Cross-Site_Request_Forgery_Prevention_Cheat_Sheet.html)。

登录成功后，响应体直接返回 `userId`、`username`、`sessionId` 和 `csrfToken`。页面刷新或打开新标签页时，客户端可携带会话 Cookie 请求 `GET /api/v1/auth/csrf?scope=session`，取得 `csrfToken` 和 `sessionId`，响应禁止缓存。后续写请求同时提交 Cookie、`X-Session-Id` 和 `X-CSRF-TOKEN`。服务端先核验 Cookie 对应的当前会话，再核验会话标识和 Token；另一个设备登录替换了会话后，旧 Cookie 将无法通过核验。登录接口调用核心用例签发会话，确认存储成功后设置 Cookie，响应体不含凭证。

默认 Cookie 名称为 `__Host-lf_session`，生产设置 Cookie 时应使用 HTTPS、`Secure`、`HttpOnly`、`Path=/` 且不设置 `Domain`；本地 HTTP 联调可显式设置 `LIVEFLOW_AUTH_SESSION_COOKIE_NAME=lf_session`，未来签发 Cookie 的代码也必须使用同一个配置。未启用 `redis` profile 时健康检查仍可访问，依赖会话的请求返回服务不可用。Spring Security 认证集成尚未实现，当前 HTTP 校验由 Servlet Filter 执行；后续接入 Spring Security 时需要迁移或协调该过滤顺序，避免重复或遗漏校验。
