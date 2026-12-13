package com.liveflow.core.auth.session;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.model.SessionCredential;

import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

/** 覆盖会话凭证的签发、严格解析和敏感信息隐藏。 */
class SessionCredentialTest {

    /** 同一账号多次签发生成独立凭证，均可解析出账号。 */
    @Test
    void issuesIndependentCredentialsAndParsesThem() {
        SessionCredential first = SessionCredential.issue(42);
        SessionCredential second = SessionCredential.issue(42);
        SessionCredential parsed = SessionCredential.parse(first.value());

        assertNotEquals(first.value(), second.value());
        assertNotEquals(first.digest(), second.digest());
        assertEquals(42, parsed.userId());
        assertEquals(first.digest(), parsed.digest());
        assertEquals(64, first.digest().length());
        assertFalse(first.toString().contains(first.value()));
    }

    /** 拒绝结构或编码不合法的会话凭证。 */
    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {
            "s2.42.AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "s1.0.AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "s1.42.short",
            "s1.42.AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB",
            "s1.9223372036854775808.AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
    })
    void rejectsMalformedCredentials(String value) {
        assertThrows(IllegalArgumentException.class, () -> SessionCredential.parse(value));
    }

    /** 拒绝零和负数账号标识。 */
    @Test
    void rejectsNonPositiveAccountIds() {
        assertThrows(IllegalArgumentException.class, () -> SessionCredential.issue(0));
        assertThrows(IllegalArgumentException.class, () -> SessionCredential.issue(-1));
    }

    /** 到达截止时刻立即失效，诊断文本不得泄露秘密。 */
    @Test
    void expiresAtTheDeadlineAndRedactsSecrets() {
        Instant deadline = Instant.parse("2026-12-09T12:00:00Z");
        LoginSession session = new LoginSession(42, UUID.randomUUID(), "private-hash", "private-token", deadline);

        assertFalse(session.isExpiredAt(deadline.minusNanos(1)));
        assertTrue(session.isExpiredAt(deadline));
        assertTrue(session.isExpiredAt(deadline.plusNanos(1)));
        assertFalse(session.toString().contains(session.credentialHash()));
        assertFalse(session.toString().contains(session.csrfToken()));
    }
}
