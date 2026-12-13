package com.liveflow.infrastructure.auth.account.security;

import com.liveflow.core.auth.account.security.PasswordHasher;
import org.springframework.context.annotation.Profile;
import org.springframework.security.crypto.argon2.Argon2PasswordEncoder;
import org.springframework.stereotype.Component;

/** 通过 Spring Security 编码和核对 Argon2id 密码哈希。 */
@Component
@Profile("mysql")
public class Argon2idPasswordHasher implements PasswordHasher {
    // 沿用旧版参数。盐 16 字节，摘要 32 字节，并行度 1，内存 19,456 KiB，迭代 2 次。
    /** 按统一参数编码和校验 Argon2id 密码。 */
    private final Argon2PasswordEncoder argon2PasswordEncoder = new Argon2PasswordEncoder(16, 32, 1, 19_456, 2);

    /** 使用独立随机盐编码新密码，持久化返回的完整编码串。 */
    @Override
    public String hash(String rawPassword) {
        return argon2PasswordEncoder.encode(rawPassword);
    }

    /** 根据已有编码中的盐和参数比对密码，避免重新生成随机盐后比较字符串。 */
    @Override
    public boolean matches(String rawPassword, String passwordHash) {
        return argon2PasswordEncoder.matches(rawPassword, passwordHash);
    }
}
