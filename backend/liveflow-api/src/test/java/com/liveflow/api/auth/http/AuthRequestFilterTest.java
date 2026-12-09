package com.liveflow.api.auth.http;

import com.liveflow.api.auth.config.AuthHttpConfiguration;
import com.liveflow.api.auth.filter.AuthRequestFilter;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.service.SessionService;
import com.liveflow.core.auth.session.persistence.SessionRepository;
import jakarta.servlet.http.Cookie;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

/** 从 HTTP 边界验证登录前请求与会话绑定 Token 的完整校验顺序。 */
class AuthRequestFilterTest {
    private LoginSession current;
    private final SessionRepository store = new SessionRepository() {
        @Override public void replace(LoginSession session) { current = session; }
        @Override public Optional<LoginSession> findCurrent(long userId) {
            return current != null && current.userId() == userId ? Optional.of(current) : Optional.empty();
        }
        @Override public boolean revokeIfCurrent(long userId, UUID id, String hash) { return false; }
    };
    private final SessionService service = new SessionService(store);
    private final AuthRequestFilter filter = new AuthRequestFilter(() -> service, "__Host-lf_session");

    @Test
    void loginRequiresBothJsonAndCustomHeader() throws Exception {
        var request = request("POST", "/api/v1/auth/login");
        request.setContentType("application/json");
        assertEquals(403, apply(request).getStatus());
        request.addHeader("X-Requested-By", "LiveFlow");
        assertEquals(200, apply(request).getStatus());
        request.setContentType("text/plain");
        assertEquals(403, apply(request).getStatus());
    }

    @Test
    void tokenAndWritesAreBoundToTheCurrentSession() throws Exception {
        var issued = service.issue(1);
        var tokenRequest = request("GET", "/api/v1/auth/csrf");
        tokenRequest.addParameter("scope", "session");
        tokenRequest.setCookies(new Cookie("__Host-lf_session", issued.credential().value()));
        var tokenResponse = apply(tokenRequest);
        assertEquals(200, tokenResponse.getStatus());
        assertTrue(tokenResponse.getContentAsString().contains(issued.session().csrfToken()));
        assertEquals("no-store", tokenResponse.getHeader("Cache-Control"));

        var write = request("POST", "/api/v1/messages");
        write.setCookies(new Cookie("__Host-lf_session", issued.credential().value()));
        assertEquals(400, apply(write).getStatus());
        write.addHeader("X-Session-Id", UUID.randomUUID().toString());
        assertEquals(409, apply(write).getStatus());
        write.removeHeader("X-Session-Id");
        write.addHeader("X-Session-Id", issued.session().sessionId().toString());
        assertEquals(403, apply(write).getStatus());
        write.addHeader("X-CSRF-TOKEN", issued.session().csrfToken());
        assertEquals(200, apply(write).getStatus());
        service.issue(1); // 新登录替换会话，旧 Cookie 即刻失效。
        assertEquals(401, apply(write).getStatus());
    }

    @Test
    void anonymousScopeAndUnavailableStoreAreRejected() throws Exception {
        var request = request("GET", "/api/v1/auth/csrf");
        request.addParameter("scope", "pre-auth");
        assertEquals(400, apply(request).getStatus());
        request.removeAllParameters();
        request.addParameter("scope", "session");
        var response = new MockHttpServletResponse();
        new AuthRequestFilter(() -> null, "__Host-lf_session").doFilter(request, response, new MockFilterChain());
        assertEquals(503, response.getStatus());
    }

    @Test
    void corsAllowsOnlyExplicitOriginsAndHeaders() throws Exception {
        var cors = new AuthHttpConfiguration().corsFilterRegistration("https://app.example.com").getFilter();
        var request = request("OPTIONS", "/api/v1/auth/login");
        request.addHeader("Origin", "https://app.example.com");
        request.addHeader("Access-Control-Request-Method", "POST");
        request.addHeader("Access-Control-Request-Headers", "content-type,x-requested-by");
        var response = new MockHttpServletResponse();
        cors.doFilter(request, response, new MockFilterChain());
        assertEquals("https://app.example.com", response.getHeader("Access-Control-Allow-Origin"));
        assertEquals("true", response.getHeader("Access-Control-Allow-Credentials"));
        request.removeHeader("Origin");
        request.addHeader("Origin", "https://evil.example.com");
        response = new MockHttpServletResponse();
        cors.doFilter(request, response, new MockFilterChain());
        assertEquals(403, response.getStatus());
        assertNull(response.getHeader("Access-Control-Allow-Origin"));
        assertThrows(IllegalArgumentException.class,
                () -> new AuthHttpConfiguration().corsFilterRegistration("https://*.example.com"));
    }

    private MockHttpServletResponse apply(MockHttpServletRequest request) throws Exception {
        var response = new MockHttpServletResponse();
        filter.doFilter(request, response, new MockFilterChain());
        return response;
    }

    private static MockHttpServletRequest request(String method, String path) {
        var request = new MockHttpServletRequest(method, path);
        request.setServletPath(path);
        return request;
    }
}
