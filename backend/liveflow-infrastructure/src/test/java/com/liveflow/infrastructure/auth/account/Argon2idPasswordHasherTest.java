package com.liveflow.infrastructure.auth.account;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.account.model.Username;
import com.liveflow.core.auth.account.persistence.UserRepository;
import com.liveflow.infrastructure.auth.account.dao.UserMapper;
import com.liveflow.infrastructure.auth.account.security.Argon2idPasswordHasher;

import java.util.Base64;

import org.junit.jupiter.api.Test;

/** 核对旧版 Argon2id 参数、盐独立性和凭证字符串的脱敏行为。 */
class Argon2idPasswordHasherTest {

    /** 确认兼容既有编码参数，同一密码重复编码使用独立盐。 */
    @Test
    void encodesWithLegacyParametersAndIndependentSalts() {
        Argon2idPasswordHasher argon2idPasswordHasher = new Argon2idPasswordHasher();
        String first = argon2idPasswordHasher.hash("Example42!");
        String second = argon2idPasswordHasher.hash("Example42!");
        String[] parts = first.split("\\$");

        assertTrue(first.startsWith("$argon2id$v=19$m=19456,t=2,p=1$"));
        assertEquals(16, Base64.getDecoder().decode(parts[4]).length);
        assertEquals(32, Base64.getDecoder().decode(parts[5]).length);
        assertNotEquals(parts[4], second.split("\\$")[4]);
        assertTrue(argon2idPasswordHasher.matches("Example42!", first));
        assertTrue(argon2idPasswordHasher.matches("Example42!", second));
        assertFalse(argon2idPasswordHasher.matches("Example42?", first));
    }

    /** 检查凭证对象的字符串输出不含密码哈希。 */
    @Test
    void credentialRepresentationsOmitPasswordHashes() {
        String hash = "sensitive-hash";
        UserAccount account = new UserAccount(7, new Username("Alice"));
        UserRepository.Credentials credentials = new UserRepository.Credentials(account, hash);
        UserMapper.StoredUser stored = new UserMapper.StoredUser(account.id(), account.username().value(), hash);

        assertFalse(credentials.toString().contains(hash));
        assertFalse(stored.toString().contains(hash));
        assertFalse(account.toString().contains(hash));
    }
}
