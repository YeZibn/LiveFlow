package com.liveflow.api.auth.http;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.api.auth.config.AuthHttpConfiguration;
import com.liveflow.api.auth.filter.AuthRequestFilter;
import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.persistence.SessionRepository;
import com.liveflow.core.auth.session.service.SessionService;
import jakarta.servlet.http.Cookie;

import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.web.filter.CorsFilter;

/** 从 HTTP 边界验证登录前请求与会话绑定 Token 的完整校验顺序。 */
class AuthRequestFilterTest {
    /** 供测试读写和核对的会话或业务状态。 */
    private LoginSession current;
    /** 供测试控制读写结果的存储替身。 */
    private final SessionRepository sessionRepository = new SessionRepository() {
        /** 替换测试账号当前会话，供后续认证读取。 */
        @Override public void replace(LoginSession session) { current = session; }
        /** 返回测试中当前有效的会话记录，缺失时返回 null。 */
        @Override public LoginSession findCurrent(long userId) {
            return current != null && current.userId() == userId ? current : null;
        }
        /** 此场景不执行注销，模拟没有可撤销的会话。 */
        @Override public boolean revokeIfCurrent(long userId, UUID id, String hash) { return false; }
    };
    /** 当前测试装配的业务组件。 */
    private final SessionService sessionService = new SessionService(sessionRepository);
    /** 当前测试装配的业务组件。 */
    private final AuthRequestFilter authRequestFilter = new AuthRequestFilter(() -> sessionService, "__Host-lf_session");

    /** 登录请求必须同时满足 JSON 类型与自定义请求头要求。 */
    @Test
    void loginRequiresBothJsonAndCustomHeader() throws Exception {
        MockHttpServletRequest request = request("POST", "/api/v1/auth/login");
        request.setContentType("application/json");
        assertEquals(403, apply(request).getStatus());
        request.addHeader("X-Requested-By", "LiveFlow");
        assertEquals(200, apply(request).getStatus());
        request.setContentType("text/plain");
        assertEquals(403, apply(request).getStatus());
    }

    /** 读取令牌和写操作必须绑定当前会话。 */
    @Test
    void tokenAndWritesAreBoundToTheCurrentSession() throws Exception {
        SessionService.IssuedSession issued = sessionService.issue(1);
        MockHttpServletRequest tokenRequest = request("GET", "/api/v1/auth/csrf");
        tokenRequest.addParameter("scope", "session");
        tokenRequest.setCookies(new Cookie("__Host-lf_session", issued.credential().value()));
        MockHttpServletResponse tokenResponse = apply(tokenRequest);
        assertEquals(200, tokenResponse.getStatus());
        assertTrue(tokenResponse.getContentAsString().contains(issued.session().csrfToken()));
        assertEquals("no-store", tokenResponse.getHeader("Cache-Control"));

        MockHttpServletRequest write = request("POST", "/api/v1/messages");
        write.setCookies(new Cookie("__Host-lf_session", issued.credential().value()));
        assertEquals(400, apply(write).getStatus());
        write.addHeader("X-Session-Id", UUID.randomUUID().toString());
        assertEquals(409, apply(write).getStatus());
        write.removeHeader("X-Session-Id");
        write.addHeader("X-Session-Id", issued.session().sessionId().toString());
        assertEquals(403, apply(write).getStatus());
        write.addHeader("X-CSRF-TOKEN", issued.session().csrfToken());
        assertEquals(200, apply(write).getStatus());
        sessionService.issue(1); // 新登录替换会话，旧 Cookie 即刻失效。
        assertEquals(401, apply(write).getStatus());
    }

    /** 拒绝越权匿名访问，在会话存储故障时保持拒绝。 */
    @Test
    void anonymousScopeAndUnavailableStoreAreRejected() throws Exception {
        MockHttpServletRequest request = request("GET", "/api/v1/auth/csrf");
        request.addParameter("scope", "pre-auth");
        assertEquals(400, apply(request).getStatus());
        request.removeAllParameters();
        request.addParameter("scope", "session");
        MockHttpServletResponse response = new MockHttpServletResponse();
        new AuthRequestFilter(() -> null, "__Host-lf_session").doFilter(request, response, new MockFilterChain());
        assertEquals(503, response.getStatus());
    }

    /** 验证跨域请求仅允许明确配置的来源和请求头。 */
    @Test
    void corsAllowsOnlyExplicitOriginsAndHeaders() throws Exception {
        CorsFilter corsFilter = new AuthHttpConfiguration().corsFilterRegistration("https://app.example.com").getFilter();
        MockHttpServletRequest request = request("OPTIONS", "/api/v1/auth/login");
        request.addHeader("Origin", "https://app.example.com");
        request.addHeader("Access-Control-Request-Method", "POST");
        request.addHeader("Access-Control-Request-Headers", "content-type,x-requested-by");
        MockHttpServletResponse response = new MockHttpServletResponse();
        corsFilter.doFilter(request, response, new MockFilterChain());
        assertEquals("https://app.example.com", response.getHeader("Access-Control-Allow-Origin"));
        assertEquals("true", response.getHeader("Access-Control-Allow-Credentials"));
        request.removeHeader("Origin");
        request.addHeader("Origin", "https://evil.example.com");
        response = new MockHttpServletResponse();
        corsFilter.doFilter(request, response, new MockFilterChain());
        assertEquals(403, response.getStatus());
        assertNull(response.getHeader("Access-Control-Allow-Origin"));
        assertThrows(IllegalArgumentException.class,
                () -> new AuthHttpConfiguration().corsFilterRegistration("https://*.example.com"));
    }

    /** 将构造的请求交给待测过滤器并观察响应。 */
    private MockHttpServletResponse apply(MockHttpServletRequest request) throws Exception {
        MockHttpServletResponse response = new MockHttpServletResponse();
        authRequestFilter.doFilter(request, response, new MockFilterChain());
        return response;
    }

    /** 创建可按场景补充认证信息的请求。 */
    private static MockHttpServletRequest request(String method, String path) {
        MockHttpServletRequest request = new MockHttpServletRequest(method, path);
        request.setServletPath(path);
        return request;
    }
}
