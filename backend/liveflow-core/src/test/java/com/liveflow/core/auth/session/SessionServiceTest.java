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

/** 检验单账号会话替换、到期及条件撤销。 */
class SessionServiceTest {
    /** 固定测试时刻，避免会话到期断言依赖实际时间。 */
    private static final Instant NOW = Instant.parse("2026-12-09T12:00:00Z");
    /** 供测试控制读写结果的存储替身。 */
    private final MemoryStore memoryStore = new MemoryStore();
    /** 当前测试装配的业务组件。 */
    private final SessionService sessionService = new SessionService(memoryStore, Clock.fixed(NOW, ZoneOffset.UTC));

    /** 新签发的完整凭证可定位并验证当前会话。 */
    @Test
    void issuesAndAuthenticatesCurrentSession() {
        SessionService.IssuedSession issued = sessionService.issue(42);
        assertEquals(NOW.plus(Duration.ofDays(7)), issued.session().expiresAt());
        assertEquals(issued.credential().digest(), issued.session().credentialHash());
        assertEquals(43, issued.session().csrfToken().length());
        assertEquals(issued.session(), sessionService.authenticate(issued.credential().value()));
        assertFalse(issued.toString().contains(issued.credential().value()));
        assertFalse(issued.toString().contains(issued.session().csrfToken()));
    }

    /** 新登录同时替换凭证和 CSRF 令牌。 */
    @Test
    void newLoginReplacesOldCredentialAndGeneratesIndependentToken() {
        SessionService.IssuedSession first = sessionService.issue(42);
        SessionService.IssuedSession second = sessionService.issue(42);
        assertNotEquals(first.session().csrfToken(), second.session().csrfToken());
        assertEquals(SessionFailure.Code.AUTH_SESSION_INACTIVE,
                assertThrows(SessionFailure.class, () -> sessionService.authenticate(first.credential().value())).code());
        assertEquals(second.session(), sessionService.authenticate(second.credential().value()));
    }

    /** 拒绝缺失、格式异常及过期的凭证。 */
    @Test
    void handlesMissingMalformedAndExpiredCredentials() {
        assertEquals(SessionFailure.Code.AUTH_REQUIRED,
                assertThrows(SessionFailure.class, () -> sessionService.authenticate(null)).code());
        assertEquals(SessionFailure.Code.AUTH_SESSION_INACTIVE,
                assertThrows(SessionFailure.class, () -> sessionService.authenticate("bad")).code());
        SessionService.IssuedSession issued = sessionService.issue(42);
        SessionService expiredSessionService = new SessionService(memoryStore, Clock.fixed(issued.session().expiresAt(), ZoneOffset.UTC));
        assertEquals(SessionFailure.Code.AUTH_SESSION_INACTIVE,
                assertThrows(SessionFailure.class, () -> expiredSessionService.authenticate(issued.credential().value())).code());
    }

    /** 无法确认会话写入时不得返回可用登录结果。 */
    @Test
    void storageFailureDoesNotReturnAUsableIssuedResult() {
        memoryStore.fail = true;
        assertEquals(SessionFailure.Code.AUTH_SERVICE_UNAVAILABLE,
                assertThrows(SessionFailure.class, () -> sessionService.issue(42)).code());
        assertEquals(SessionFailure.Code.AUTH_SERVICE_UNAVAILABLE,
                assertThrows(SessionFailure.class,
                        () -> sessionService.authenticate(SessionCredential.issue(42).value())).code());
    }

    /** 模拟验证后撤销前发生新登录，旧请求不能误删新会话。 */
    @Test
    void logoutDoesNotDeleteAReplacementBetweenAuthenticationAndRevoke() {
        SessionService.IssuedSession first = sessionService.issue(42);
        SessionCredential replacement = SessionCredential.issue(42);
        memoryStore.replaceBeforeRevoke = new LoginSession(42, UUID.randomUUID(), replacement.digest(),
                "new-token", NOW.plus(Duration.ofDays(7)));
        assertFalse(sessionService.logout(first.credential().value()));
        assertEquals(memoryStore.replaceBeforeRevoke, sessionService.authenticate(replacement.value()));
        assertTrue(sessionService.logout(replacement.value()));
        assertNull(memoryStore.findCurrent(42));
    }

    /** 模拟共享存储，允许在核验与条件删除之间插入另一次登录。 */
    private static final class MemoryStore implements SessionRepository {
        /** 供测试读写和核对的会话或业务状态。 */
        private LoginSession current;
        /** 在撤销前插入新登录，复现条件删除竞争。 */
        private LoginSession replaceBeforeRevoke;
        /** 启用后模拟底层操作失败。 */
        private boolean fail;

        /** 替换测试账号当前会话，供后续认证读取。 */
        @Override
        public void replace(LoginSession session) {
            requireAvailable();
            current = session;
        }

        /** 返回测试中当前有效的会话记录，缺失时返回 null。 */
        @Override
        public LoginSession findCurrent(long userId) {
            requireAvailable();
            return current != null && current.userId() == userId ? current : null;
        }

        /** 仅撤销仍匹配的会话，避免删除新登录。 */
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

        /** 按故障开关模拟会话存储不可用。 */
        private void requireAvailable() {
            if (fail) {
                throw new SessionStorageException("测试存储不可用");
            }
        }
    }
}
