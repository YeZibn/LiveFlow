## 1. 账号规则与用例

- [x] 1.1 在 `core.auth.account` 建立 `Username`、`UserAccount` 与 `PasswordPolicy`，验证用户名、新密码与凭证输入的边界。
- [x] 1.2 定义 `UserRepository`、`PasswordHasher` 和 `AccountService`，实现账号创建、凭证核对、账号缺失占位校验及依赖故障传播。

## 2. 存储、密码与运行装配

- [x] 2.1 加入账号所需的最小 MySQL、MyBatis 和 Flyway 接入，在 MySQL 启用时加载账号装配和迁移。
- [x] 2.2 编写 `users` 建表迁移及 MyBatis 仓储，验证原样查询、生成 ID 回填和用户名唯一约束的异常映射。
- [x] 2.3 实现 Argon2id 编码与校验，验证旧版参数、随机盐、正确和错误密码，以及账号摘要和凭证对象的敏感字段边界。

## 3. 集成验收

- [x] 3.1 在真实 MySQL 验证空库迁移、重复启动、仅大小写不同的账号、同名并发创建及密码核对。
- [x] 3.2 运行后端构建并验证无 MySQL 时 API 仍可默认启动，更新账号设计的验证状态和本地验收说明。
