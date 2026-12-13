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
    /** 测试账号及对应的凭证数据。 */
    private final Accounts accounts = new Accounts();
    /** 供测试控制读写结果的存储替身。 */
    private final Sessions sessions = new Sessions();
    /** 供测试读写和核对的会话或业务状态。 */
    private final SessionService sessionService = new SessionService(sessions);
    /** 当前测试装配的业务组件。 */
    private final LoginService loginService = new LoginService(new AccountService(accounts, new TestHasher()), sessionService);
    /** 供测试控制读写结果的存储替身。 */
    private final TestCaptchaStore testCaptchaStore = new TestCaptchaStore(CaptchaPurpose.LOGIN);
    /** 当前测试装配的业务组件。 */
    private final CaptchaService captchaService = new CaptchaService(testCaptchaStore);
    /** 控制测试中的额度申请结果。 */
    private final MemoryLimit memoryLimit = new MemoryLimit();
    /** 控制测试中的额度申请结果。 */
    private final LoginRateLimitService loginRateLimitService = new LoginRateLimitService(memoryLimit, 60, 5);
    /** 当前测试装配的业务组件。 */
    private final LoginController loginController = new LoginController(loginService, captchaService, loginRateLimitService, "__Host-lf_session", true);
    /** 模拟 HTTP 请求并断言状态码和响应体。 */
    private final org.springframework.test.web.servlet.MockMvc mockMvc = MockMvcBuilders.standaloneSetup(loginController)
            .setControllerAdvice(new CaptchaExceptionHandler(), new LoginRateLimitExceptionHandler())
            .addFilters(new AuthRequestFilter(() -> sessionService, "__Host-lf_session"))
            .build();

    /** 验证码失败不能创建登录会话。 */
    @Test
    void invalidCaptchaRejectsLoginBeforeCreatingSession() throws Exception {
        org.springframework.mock.web.MockHttpServletResponse response = mockMvc.perform(
                post("/api/v1/auth/login").servletPath("/api/v1/auth/login")
                        .contentType("application/json").header("X-Requested-By", "LiveFlow")
                        .content("{\"username\":\"Alice_01\",\"password\":\"correct\","
                                + "\"captchaId\":\"550e8400-e29b-41d4-a716-446655440000\","
                                + "\"captchaAnswer\":\"2\"}"))
                .andReturn().getResponse();
        assertEquals(400, response.getStatus());
        assertTrue(response.getContentAsString().contains("AUTH_CAPTCHA_INVALID"));
        assertNull(response.getHeader(HttpHeaders.SET_COOKIE));
        assertNull(sessions.current);
        assertEquals(0, memoryLimit.calls);
    }

    /** 账号输入不合法时保留验证码及限流额度。 */
    @Test
    void invalidAccountInputDoesNotConsumeCaptchaOrLimit() throws Exception {
        org.springframework.mock.web.MockHttpServletResponse response = mockMvc.perform(
                post("/api/v1/auth/login").servletPath("/api/v1/auth/login")
                        .contentType("application/json").header("X-Requested-By", "LiveFlow")
                        .content("{\"username\":\"a\",\"password\":\"correct\","
                                + "\"captchaId\":\"550e8400-e29b-41d4-a716-446655440000\","
                                + "\"captchaAnswer\":\"1\"}"))
                .andReturn().getResponse();
        assertEquals(400, response.getStatus());
        assertEquals(0, memoryLimit.calls);
        assertEquals(0, testCaptchaStore.consumes);
        assertNull(sessions.current);
    }

    /** 超限或无法判断额度时不得进入密码核验。 */
    @Test
    void rejectsExceededAndUnavailableLimitsBeforePasswordCheck() throws Exception {
        memoryLimit.waitMillis = 1001;
        org.springframework.mock.web.MockHttpServletResponse limited = validLogin();
        assertEquals(429, limited.getStatus());
        assertEquals("2", limited.getHeader(HttpHeaders.RETRY_AFTER));
        assertTrue(limited.getContentAsString().contains("AUTH_RATE_LIMITED"));
        assertNull(sessions.current);
        memoryLimit.fail = true;
        org.springframework.mock.web.MockHttpServletResponse unavailable = validLogin();
        assertEquals(503, unavailable.getStatus());
        assertTrue(unavailable.getContentAsString().contains("AUTH_SERVICE_UNAVAILABLE"));
        assertNull(sessions.current);
    }

    /** 构造符合协议的登录请求，便于隔离单个失败条件。 */
    private org.springframework.mock.web.MockHttpServletResponse validLogin() throws Exception {
        return mockMvc.perform(post("/api/v1/auth/login").servletPath("/api/v1/auth/login")
                .contentType("application/json").header("X-Requested-By", "LiveFlow")
                .content("{\"username\":\"Alice_01\",\"password\":\"correct\","
                        + "\"captchaId\":\"550e8400-e29b-41d4-a716-446655440000\",\"captchaAnswer\":\"1\"}"))
                .andReturn().getResponse();
    }

    /** 记录额度申请并模拟限流等待或存储失败。 */
    private static final class MemoryLimit implements LoginRateLimitRepository {
        /** 记录调用次数，检查失败路径是否产生额外操作。 */
        private int calls;
        /** 模拟限流剩余毫秒数。 */
        private long waitMillis;
        /** 启用后模拟底层操作失败。 */
        private boolean fail;
        /** 模拟额度占用或故障，让测试控制后续流程是否执行。 */
        @Override public long tryAcquire(String username, Duration window, int maxAttempts) {
            calls++;
            if (fail) throw new LoginRateLimitStorageException("unavailable");
            return waitMillis;
        }
    }

    /** 验证登录 Cookie 与返回的 CSRF 令牌属于同一会话。 */
    @Test
    void successfulLoginReturnsCookieAndCurrentCsrfToken() throws Exception {
        MockHttpServletResponse response = mockMvc.perform(post("/api/v1/auth/login").servletPath("/api/v1/auth/login")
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
        assertEquals(sessions.current, sessionService.authenticate(credential));
        String body = response.getContentAsString();
        ObjectMapper objectMapper = new ObjectMapper();
        JsonNode loginBody = objectMapper.readTree(body);
        assertEquals("Alice_01", loginBody.get("username").asString());
        assertEquals(sessions.current.sessionId().toString(), loginBody.get("sessionId").asString());
        assertEquals(sessions.current.csrfToken(), loginBody.get("csrfToken").asString());
        assertFalse(body.contains(credential));

        // 模拟页面刷新，仅携带登录 Cookie 恢复同一会话的标识和令牌。
        MockHttpServletResponse restored = mockMvc.perform(get("/api/v1/auth/csrf")
                        .servletPath("/api/v1/auth/csrf")
                        .param("scope", "session")
                        .cookie(new Cookie("__Host-lf_session", credential)))
                .andReturn().getResponse();
        assertEquals(200, restored.getStatus());
        JsonNode restoredBody = objectMapper.readTree(restored.getContentAsString());
        assertEquals(loginBody.get("sessionId"), restoredBody.get("sessionId"));
        assertEquals(loginBody.get("csrfToken"), restoredBody.get("csrfToken"));
    }

    /** 凭证无效或写入结果不明时不得下发登录 Cookie。 */
    @Test
    void rejectsInvalidCredentialsAndUncertainStorageWithoutCookie() throws Exception {
        MockHttpServletResponse bad = mockMvc.perform(post("/api/v1/auth/login").servletPath("/api/v1/auth/login")
                .contentType("application/json").header("X-Requested-By", "LiveFlow")
                .content("{\"username\":\"Alice_01\",\"password\":\"bad\",\"captchaId\":\"550e8400-e29b-41d4-a716-446655440000\",\"captchaAnswer\":\"1\"}"))
                .andReturn().getResponse();
        assertEquals(401, bad.getStatus());
        assertTrue(bad.getContentAsString().contains("INVALID_CREDENTIALS"));
        assertNull(bad.getHeader(HttpHeaders.SET_COOKIE));
        sessions.fail = true;
        MockHttpServletResponse unavailable = mockMvc.perform(post("/api/v1/auth/login").servletPath("/api/v1/auth/login")
                .contentType("application/json").header("X-Requested-By", "LiveFlow")
                .content("{\"username\":\"Alice_01\",\"password\":\"correct\",\"captchaId\":\"550e8400-e29b-41d4-a716-446655440000\",\"captchaAnswer\":\"1\"}"))
                .andReturn().getResponse();
        assertEquals(503, unavailable.getStatus());
        assertNull(unavailable.getHeader(HttpHeaders.SET_COOKIE));
    }

    /** 核对登录前置条件与 Cookie 安全配置。 */
    @Test
    void validatesCookieSecurityAndLoginPrecondition() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> new LoginController(loginService, captchaService, loginRateLimitService, "__Host-lf_session", false));
        assertDoesNotThrow(() -> new LoginController(loginService, captchaService, loginRateLimitService, "lf_session", false));
        MockHttpServletResponse rejected = mockMvc.perform(post("/api/v1/auth/login").servletPath("/api/v1/auth/login")
                .contentType("application/json").content("{\"username\":\"Alice_01\",\"password\":\"correct\",\"captchaId\":\"550e8400-e29b-41d4-a716-446655440000\",\"captchaAnswer\":\"1\"}"))
                .andReturn().getResponse();
        assertEquals(403, rejected.getStatus());
        assertNull(sessions.current);
    }

    /** 用受控账号数据替代持久化，观察凭证查询或写入。 */
    private static final class Accounts implements UserRepository {
        /** 当前场景不应进入该分支，意外调用时立即使测试失败。 */
        @Override public UserAccount insert(Username username, String hash) { throw new UnsupportedOperationException(); }
        /** 按账号读取测试凭证，缺失时返回 null。 */
        @Override public Credentials findCredentials(Username username) {
            if (!username.value().equals("Alice_01")) return null;
            return new Credentials(new UserAccount(42, username), "hash:correct");
        }
    }
    /** 仅为测试提供可重复的密码比对结果。 */
    private static final class TestHasher implements PasswordHasher {
        /** 生成仅供测试使用的占位编码，跳过真实密码哈希计算。 */
        @Override public String hash(String value) { return "hash:" + value; }
        /** 用测试替身模拟核验结果，不执行真实密码算法。 */
        @Override public boolean matches(String value, String hash) { return hash(value).equals(hash); }
    }
    /** 控制会话写入结果，覆盖写入失败场景。 */
    private static final class Sessions implements SessionRepository {
        /** 供测试读写和核对的会话或业务状态。 */
        private LoginSession current;
        /** 启用后模拟底层操作失败。 */
        private boolean fail;
        /** 替换测试账号当前会话，供后续认证读取。 */
        @Override public void replace(LoginSession session) {
            current = session;
            // 模拟写入可能已成功，但调用方未能确认结果。
            if (fail) throw new SessionStorageException("无法确认写入结果");
        }
        /** 返回测试中当前有效的会话记录，缺失时返回 null。 */
        @Override public LoginSession findCurrent(long id) {
            return current != null && current.userId() == id ? current : null;
        }
        /** 当前场景不应进入该分支，意外调用时立即使测试失败。 */
        @Override public boolean revokeIfCurrent(long id, UUID sessionId, String hash) {
            throw new UnsupportedOperationException();
        }
    }
}
