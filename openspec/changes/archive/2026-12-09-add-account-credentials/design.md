## Context

重建分支已具备 MVC 骨架，默认启动可独立响应健康检查。账号实现以[认证模块设计](../../../../docs/design/auth/design.md)为依据。当前尚无 MySQL 数据源和迁移，账号变更只补齐建表与验证所需的接入。

## Goals / Non-Goals

**Goals**

- 建立可独立测试的账号规则和用例，并由 MySQL 提供并发唯一性保证。
- 在启用 MySQL 时装配账号用例和迁移，保留骨架的默认启动行为。

**Non-Goals**

注册和登录 HTTP 端点、会话、CSRF、验证码、限流及生产数据库部署。

## Decisions

1. **账号规则集中在 `core.auth.account`。** `Username` 保存原样合法账号名，`UserAccount` 只表达 ID 和用户名，`PasswordPolicy` 区分创建密码与核对凭证的输入规则。一个 `AccountService` 编排两项用例，通过 `UserRepository` 和 `PasswordHasher` 访问外部实现。凭证结果和 SQL 映射类型留在各自边界，避免哈希跟随账号摘要流转。
2. **由 MySQL 裁决并发重名。** MyBatis Mapper、仓储和 Flyway 迁移放在 `infrastructure`。首次迁移直接建立 `users.username` 的 `ascii_bin` 列与 `uk_users_username` 唯一索引。创建路径在数据库事务外编码密码，再尝试单次插入并取回生成 ID。仓储只把该索引的冲突转换成账号重名。
3. **在 `infrastructure` 实现 Argon2id。** 通过 Spring Security Crypto 和 Bouncy Castle 实现 `PasswordHasher`。按旧版参数编码，校验使用已存编码串。账号不存在时，针对预生成的占位哈希执行一次校验。账号用例只暴露通用凭证失败，并单独传播存储故障。
4. **通过显式运行配置接入 MySQL。** `api` 承接环境参数并装配账号用例。MyBatis、数据源与 Flyway 随 MySQL 配置启用，默认启动时无需数据库。依赖版本在实现时按现有 Spring Boot 版本核对并写入构建清单。

## Risks / Trade-offs

- MySQL 默认排序规则可能改变大小写相等语义。把规则固定在用户名列，并使用真实 MySQL 验证等值查询及并发冲突。
- JDBC 依赖可能触发自动配置并影响默认启动。以独立启动和启用 MySQL 两种模式验收装配。
- 密码哈希属于敏感凭证数据。账号摘要和业务日志仅使用允许公开的字段，内部凭证对象的字符串表示隐藏哈希。

## Migration Plan

在空库运行账号的首次 Flyway 迁移，现有已应用迁移保留原样。先用隔离的 MySQL 实例验证首次启动和重复启动，再验证未启用 MySQL 时的骨架健康检查。
