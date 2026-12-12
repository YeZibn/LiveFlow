package com.liveflow.core.auth.session;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.liveflow.core.auth.session.exception.SessionFailure;
import com.liveflow.core.auth.session.exception.SessionStorageException;
import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.model.SessionCredential;
import com.liveflow.core.auth.session.persistence.SessionRepository;
import com.liveflow.core.auth.session.service.SessionService;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;

import org.junit.jupiter.api.Test;

class SessionServiceTest {
    private static final Instant NOW = Instant.parse("2026-12-09T12:00:00Z");
    private final MemoryStore store = new MemoryStore();
    private final SessionService service = new SessionService(store, Clock.fixed(NOW, ZoneOffset.UTC));

    @Test
    void issuesAndAuthenticatesCurrentSession() {
        SessionService.IssuedSession issued = service.issue(42);
        assertEquals(NOW.plus(Duration.ofDays(7)), issued.session().expiresAt());
        assertEquals(issued.credential().digest(), issued.session().credentialHash());
        assertEquals(43, issued.session().csrfToken().length());
        assertEquals(issued.session(), service.authenticate(issued.credential().value()));
        assertFalse(issued.toString().contains(issued.credential().value()));
        assertFalse(issued.toString().contains(issued.session().csrfToken()));
    }

    @Test
    void newLoginReplacesOldCredentialAndGeneratesIndependentToken() {
        SessionService.IssuedSession first = service.issue(42);
        SessionService.IssuedSession second = service.issue(42);
        assertNotEquals(first.session().csrfToken(), second.session().csrfToken());
        assertEquals(SessionFailure.Code.AUTH_SESSION_INACTIVE,
                assertThrows(SessionFailure.class, () -> service.authenticate(first.credential().value())).code());
        assertEquals(second.session(), service.authenticate(second.credential().value()));
    }

    @Test
    void handlesMissingMalformedAndExpiredCredentials() {
        assertEquals(SessionFailure.Code.AUTH_REQUIRED,
                assertThrows(SessionFailure.class, () -> service.authenticate(null)).code());
        assertEquals(SessionFailure.Code.AUTH_SESSION_INACTIVE,
                assertThrows(SessionFailure.class, () -> service.authenticate("bad")).code());
        SessionService.IssuedSession issued = service.issue(42);
        SessionService expired = new SessionService(store, Clock.fixed(issued.session().expiresAt(), ZoneOffset.UTC));
        assertEquals(SessionFailure.Code.AUTH_SESSION_INACTIVE,
                assertThrows(SessionFailure.class, () -> expired.authenticate(issued.credential().value())).code());
    }

    @Test
    void storageFailureDoesNotReturnAUsableIssuedResult() {
        store.fail = true;
        assertEquals(SessionFailure.Code.AUTH_SERVICE_UNAVAILABLE,
                assertThrows(SessionFailure.class, () -> service.issue(42)).code());
        assertEquals(SessionFailure.Code.AUTH_SERVICE_UNAVAILABLE,
                assertThrows(SessionFailure.class,
                        () -> service.authenticate(SessionCredential.issue(42).value())).code());
    }

    @Test
    void logoutDoesNotDeleteAReplacementBetweenAuthenticationAndRevoke() {
        SessionService.IssuedSession first = service.issue(42);
        SessionCredential replacement = SessionCredential.issue(42);
        store.replaceBeforeRevoke = new LoginSession(42, UUID.randomUUID(), replacement.digest(),
                "new-token", NOW.plus(Duration.ofDays(7)));
        assertFalse(service.logout(first.credential().value()));
        assertEquals(store.replaceBeforeRevoke, service.authenticate(replacement.value()));
        assertTrue(service.logout(replacement.value()));
        assertNull(store.findCurrent(42));
    }

    /** 模拟共享存储，允许在核验与条件删除之间插入另一次登录。 */
    private static final class MemoryStore implements SessionRepository {
        private LoginSession current;
        private LoginSession replaceBeforeRevoke;
        private boolean fail;

        @Override
        public void replace(LoginSession session) {
            requireAvailable();
            current = session;
        }

        @Override
        public LoginSession findCurrent(long userId) {
            requireAvailable();
            return current != null && current.userId() == userId ? current : null;
        }

        @Override
        public boolean revokeIfCurrent(long userId, UUID sessionId, String credentialHash) {
            requireAvailable();
            if (replaceBeforeRevoke != null) {
                current = replaceBeforeRevoke;
            }
            if (current == null || current.userId() != userId || !current.sessionId().equals(sessionId)
                    || !current.credentialHash().equals(credentialHash)) {
                return false;
            }
            current = null;
            return true;
        }

        private void requireAvailable() {
            if (fail) {
                throw new SessionStorageException("测试存储不可用");
            }
        }
    }
}
