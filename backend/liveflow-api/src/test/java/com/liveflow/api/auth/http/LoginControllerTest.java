package com.liveflow.api.auth.http;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import com.liveflow.api.auth.controller.LoginController;
import com.liveflow.api.auth.exception.CaptchaExceptionHandler;
import com.liveflow.api.auth.exception.LoginRateLimitExceptionHandler;
import com.liveflow.api.auth.filter.AuthRequestFilter;
import com.liveflow.core.auth.account.exception.AccountFailure;
import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.account.model.Username;
import com.liveflow.core.auth.account.persistence.UserRepository;
import com.liveflow.core.auth.account.security.PasswordHasher;
import com.liveflow.core.auth.account.service.AccountService;
import com.liveflow.core.auth.captcha.model.CaptchaPurpose;
import com.liveflow.core.auth.captcha.service.CaptchaService;
import com.liveflow.core.auth.login.service.LoginService;
import com.liveflow.core.auth.ratelimit.exception.LoginRateLimitStorageException;
import com.liveflow.core.auth.ratelimit.persistence.LoginRateLimitRepository;
import com.liveflow.core.auth.ratelimit.service.LoginRateLimitService;
import com.liveflow.core.auth.session.exception.SessionStorageException;
import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.persistence.SessionRepository;
import com.liveflow.core.auth.session.service.SessionService;

import jakarta.servlet.http.Cookie;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/** 验证 HTTP 过滤、登录用例与 Cookie 响应之间的衔接。 */
class LoginControllerTest {
    private final Accounts accounts = new Accounts();
    private final Sessions store = new Sessions();
    private final SessionService sessions = new SessionService(store);
    private final LoginService login = new LoginService(new AccountService(accounts, new TestHasher()), sessions);
    private final TestCaptchaStore captchaStore = new TestCaptchaStore(CaptchaPurpose.LOGIN);
    private final CaptchaService captcha = new CaptchaService(captchaStore);
    private final MemoryLimit limit = new MemoryLimit();
    private final LoginRateLimitService limiter = new LoginRateLimitService(limit, 60, 5);
    private final LoginController controller = new LoginController(login, captcha, limiter, "__Host-lf_session", true);
    private final org.springframework.test.web.servlet.MockMvc mvc = MockMvcBuilders.standaloneSetup(controller)
            .setControllerAdvice(new CaptchaExceptionHandler(), new LoginRateLimitExceptionHandler())
            .addFilters(new AuthRequestFilter(() -> sessions, "__Host-lf_session"))
            .build();

    @Test
    void invalidCaptchaRejectsLoginBeforeCreatingSession() throws Exception {
        org.springframework.mock.web.MockHttpServletResponse response = mvc.perform(
                post("/api/v1/auth/login").servletPath("/api/v1/auth/login")
                        .contentType("application/json").header("X-Requested-By", "LiveFlow")
                        .content("{\"username\":\"Alice_01\",\"password\":\"correct\","
                                + "\"captchaId\":\"550e8400-e29b-41d4-a716-446655440000\","
                                + "\"captchaAnswer\":\"2\"}"))
                .andReturn().getResponse();
        assertEquals(400, response.getStatus());
        assertTrue(response.getContentAsString().contains("AUTH_CAPTCHA_INVALID"));
        assertNull(response.getHeader(HttpHeaders.SET_COOKIE));
        assertNull(store.current);
        assertEquals(0, limit.calls);
    }

    @Test
    void invalidAccountInputDoesNotConsumeCaptchaOrLimit() throws Exception {
        org.springframework.mock.web.MockHttpServletResponse response = mvc.perform(
                post("/api/v1/auth/login").servletPath("/api/v1/auth/login")
                        .contentType("application/json").header("X-Requested-By", "LiveFlow")
                        .content("{\"username\":\"a\",\"password\":\"correct\","
                                + "\"captchaId\":\"550e8400-e29b-41d4-a716-446655440000\","
                                + "\"captchaAnswer\":\"1\"}"))
                .andReturn().getResponse();
        assertEquals(400, response.getStatus());
        assertEquals(0, limit.calls);
        assertEquals(0, captchaStore.consumes);
        assertNull(store.current);
    }

    @Test
    void rejectsExceededAndUnavailableLimitsBeforePasswordCheck() throws Exception {
        limit.waitMillis = 1001;
        org.springframework.mock.web.MockHttpServletResponse limited = validLogin();
        assertEquals(429, limited.getStatus());
        assertEquals("2", limited.getHeader(HttpHeaders.RETRY_AFTER));
        assertTrue(limited.getContentAsString().contains("AUTH_RATE_LIMITED"));
        assertNull(store.current);
        limit.fail = true;
        org.springframework.mock.web.MockHttpServletResponse unavailable = validLogin();
        assertEquals(503, unavailable.getStatus());
        assertTrue(unavailable.getContentAsString().contains("AUTH_SERVICE_UNAVAILABLE"));
        assertNull(store.current);
    }

    private org.springframework.mock.web.MockHttpServletResponse validLogin() throws Exception {
        return mvc.perform(post("/api/v1/auth/login").servletPath("/api/v1/auth/login")
                .contentType("application/json").header("X-Requested-By", "LiveFlow")
                .content("{\"username\":\"Alice_01\",\"password\":\"correct\","
                        + "\"captchaId\":\"550e8400-e29b-41d4-a716-446655440000\",\"captchaAnswer\":\"1\"}"))
                .andReturn().getResponse();
    }

    private static final class MemoryLimit implements LoginRateLimitRepository {
        private int calls;
        private long waitMillis;
        private boolean fail;
        @Override public long tryAcquire(String username, Duration window, int maxAttempts) {
            calls++;
            if (fail) throw new LoginRateLimitStorageException("unavailable");
            return waitMillis;
        }
    }

    @Test
    void successfulLoginReturnsCookieAndCurrentCsrfToken() throws Exception {
        MockHttpServletResponse response = mvc.perform(post("/api/v1/auth/login").servletPath("/api/v1/auth/login")
                .contentType("application/json").header("X-Requested-By", "LiveFlow")
                .content("{\"username\":\"Alice_01\",\"password\":\"correct\",\"captchaId\":\"550e8400-e29b-41d4-a716-446655440000\",\"captchaAnswer\":\"1\"}"))
                .andReturn().getResponse();
        assertEquals(200, response.getStatus());
        String cookie = response.getHeader(HttpHeaders.SET_COOKIE);
        assertNotNull(cookie);
        assertTrue(cookie.startsWith("__Host-lf_session="));
        assertTrue(cookie.contains("HttpOnly"));
        assertTrue(cookie.contains("Secure"));
        assertTrue(cookie.contains("Path=/"));
        assertTrue(cookie.contains("SameSite=Lax"));
        assertFalse(cookie.contains("Domain="));
        assertEquals("no-store", response.getHeader(HttpHeaders.CACHE_CONTROL));
        String credential = cookie.substring(cookie.indexOf('=') + 1, cookie.indexOf(';'));
        assertEquals(store.current, sessions.authenticate(credential));
        String body = response.getContentAsString();
        ObjectMapper mapper = new ObjectMapper();
        JsonNode loginBody = mapper.readTree(body);
        assertEquals("Alice_01", loginBody.get("username").asString());
        assertEquals(store.current.sessionId().toString(), loginBody.get("sessionId").asString());
        assertEquals(store.current.csrfToken(), loginBody.get("csrfToken").asString());
        assertFalse(body.contains(credential));

        // 模拟页面刷新，仅携带登录 Cookie 恢复同一会话的标识和令牌。
        MockHttpServletResponse restored = mvc.perform(get("/api/v1/auth/csrf")
                        .servletPath("/api/v1/auth/csrf")
                        .param("scope", "session")
                        .cookie(new Cookie("__Host-lf_session", credential)))
                .andReturn().getResponse();
        assertEquals(200, restored.getStatus());
        JsonNode restoredBody = mapper.readTree(restored.getContentAsString());
        assertEquals(loginBody.get("sessionId"), restoredBody.get("sessionId"));
        assertEquals(loginBody.get("csrfToken"), restoredBody.get("csrfToken"));
    }

    @Test
    void rejectsInvalidCredentialsAndUncertainStorageWithoutCookie() throws Exception {
        MockHttpServletResponse bad = mvc.perform(post("/api/v1/auth/login").servletPath("/api/v1/auth/login")
                .contentType("application/json").header("X-Requested-By", "LiveFlow")
                .content("{\"username\":\"Alice_01\",\"password\":\"bad\",\"captchaId\":\"550e8400-e29b-41d4-a716-446655440000\",\"captchaAnswer\":\"1\"}"))
                .andReturn().getResponse();
        assertEquals(401, bad.getStatus());
        assertTrue(bad.getContentAsString().contains("INVALID_CREDENTIALS"));
        assertNull(bad.getHeader(HttpHeaders.SET_COOKIE));
        store.fail = true;
        MockHttpServletResponse unavailable = mvc.perform(post("/api/v1/auth/login").servletPath("/api/v1/auth/login")
                .contentType("application/json").header("X-Requested-By", "LiveFlow")
                .content("{\"username\":\"Alice_01\",\"password\":\"correct\",\"captchaId\":\"550e8400-e29b-41d4-a716-446655440000\",\"captchaAnswer\":\"1\"}"))
                .andReturn().getResponse();
        assertEquals(503, unavailable.getStatus());
        assertNull(unavailable.getHeader(HttpHeaders.SET_COOKIE));
    }

    @Test
    void validatesCookieSecurityAndLoginPrecondition() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> new LoginController(login, captcha, limiter, "__Host-lf_session", false));
        assertDoesNotThrow(() -> new LoginController(login, captcha, limiter, "lf_session", false));
        MockHttpServletResponse rejected = mvc.perform(post("/api/v1/auth/login").servletPath("/api/v1/auth/login")
                .contentType("application/json").content("{\"username\":\"Alice_01\",\"password\":\"correct\",\"captchaId\":\"550e8400-e29b-41d4-a716-446655440000\",\"captchaAnswer\":\"1\"}"))
                .andReturn().getResponse();
        assertEquals(403, rejected.getStatus());
        assertNull(store.current);
    }

    private static final class Accounts implements UserRepository {
        @Override public UserAccount insert(Username username, String hash) { throw new UnsupportedOperationException(); }
        @Override public Credentials findCredentials(Username username) {
            if (!username.value().equals("Alice_01")) return null;
            return new Credentials(new UserAccount(42, username), "hash:correct");
        }
    }
    private static final class TestHasher implements PasswordHasher {
        @Override public String hash(String value) { return "hash:" + value; }
        @Override public boolean matches(String value, String hash) { return hash(value).equals(hash); }
    }
    private static final class Sessions implements SessionRepository {
        private LoginSession current;
        private boolean fail;
        @Override public void replace(LoginSession session) {
            current = session;
            // 模拟写入可能已成功，但调用方未能确认结果。
            if (fail) throw new SessionStorageException("无法确认写入结果");
        }
        @Override public LoginSession findCurrent(long id) {
            return current != null && current.userId() == id ? current : null;
        }
        @Override public boolean revokeIfCurrent(long id, UUID sessionId, String hash) {
            throw new UnsupportedOperationException();
        }
    }
}
