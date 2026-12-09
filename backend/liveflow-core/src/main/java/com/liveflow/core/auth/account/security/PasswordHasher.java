package com.liveflow.core.auth.account.security;

/** 定义账号用例需要的密码编码和比对能力。 */
public interface PasswordHasher {
    /**
     * 使用独立随机盐编码密码。
     * @param rawPassword 原始密码
     * @return 包含算法、成本参数、盐和摘要的完整编码串
     */
    String hash(String rawPassword);

    /**
     * 按已存编码串的参数核对原始密码。
     * @param rawPassword 本次用于核对的原始密码
     * @param passwordHash 存储中读出的完整编码串
     * @return 密码匹配时为 true
     */
    boolean matches(String rawPassword, String passwordHash);
}
