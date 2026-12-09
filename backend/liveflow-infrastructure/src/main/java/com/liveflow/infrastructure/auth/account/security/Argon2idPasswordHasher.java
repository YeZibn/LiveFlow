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
    private final Argon2PasswordEncoder encoder = new Argon2PasswordEncoder(16, 32, 1, 19_456, 2);

    @Override
    public String hash(String rawPassword) {
        return encoder.encode(rawPassword);
    }

    @Override
    public boolean matches(String rawPassword, String passwordHash) {
        return encoder.matches(rawPassword, passwordHash);
    }
}
