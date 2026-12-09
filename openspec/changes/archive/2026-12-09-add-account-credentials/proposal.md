## Why

LiveFlow 的注册和登录需要共享一套账号身份与密码规则。先落地账号持久化和凭证核对，后续 HTTP 流程即可复用这两个用例。

## What Changes

- 新增账号创建与凭证核对用例，复刻旧版用户名大小写、密码复杂度和登录输入边界。
- 建立 `users` 表，由数据库唯一索引裁决同名并发，使用 Argon2id 编码并校验密码。
- 补齐账号迁移和验收所需的最小 MySQL 数据源、MyBatis 与 Flyway 装配，保留默认配置下的独立启动。

## Capabilities

### New Capabilities

- `user-auth` — 定义账号身份、凭证存储和核对的基础行为，供后续认证用例复用。

### Modified Capabilities

无。

## Impact

涉及 `core` 的账号规则和用例、`infrastructure` 的持久化与密码编码、`api` 的运行配置及数据库迁移。HTTP 注册、登录、会话、CSRF、验证码和限流各自留到后续变更。
