package com.liveflow.core.auth.account.model;

/**
 * 创建和凭证核对用例共享的账号摘要。
 * @param id 持久化存储分配的账号 ID
 * @param username 保留大小写的用户名
 */
public record UserAccount(long id, Username username) {}
