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

class SessionCredentialTest {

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

    @Test
    void rejectsNonPositiveAccountIds() {
        assertThrows(IllegalArgumentException.class, () -> SessionCredential.issue(0));
        assertThrows(IllegalArgumentException.class, () -> SessionCredential.issue(-1));
    }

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
