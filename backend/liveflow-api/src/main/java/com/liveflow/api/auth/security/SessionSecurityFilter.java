package com.liveflow.api.auth.security;

import com.liveflow.core.auth.AuthFailure;
import com.liveflow.core.auth.service.AuthService;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.List;
import java.util.regex.Pattern;
import org.springframework.http.HttpMethod;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.csrf.CsrfFilter;
import org.springframework.security.web.servlet.util.matcher.PathPatternRequestMatcher;
import org.springframework.security.web.util.matcher.OrRequestMatcher;
import org.springframework.web.filter.OncePerRequestFilter;

import static com.liveflow.core.auth.AuthFailure.Code.*;

/** 在进入业务前验证会话 Cookie、页面操作目标与适用的 CSRF。 */
public final class SessionSecurityFilter extends OncePerRequestFilter {
    public static final String ANONYMOUS_SESSION_ATTRIBUTE = "liveflow.auth.verifiedAnonymousSession";
    private static final String SESSION_HEADER = "X-Session-Id";
    private static final Pattern SESSION_ID = Pattern.compile("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}");
    private static final PathPatternRequestMatcher.Builder PATHS = PathPatternRequestMatcher.withDefaults();
    private static final PathPatternRequestMatcher ISSUANCE = PATHS.matcher(HttpMethod.GET, "/api/v1/auth/csrf");
    private static final PathPatternRequestMatcher CAPTCHA = PATHS.matcher(HttpMethod.GET, "/api/v1/auth/captcha");
    private static final PathPatternRequestMatcher ME = PATHS.matcher(HttpMethod.GET, "/api/v1/auth/me");
    private static final PathPatternRequestMatcher API = PATHS.matcher("/api/v1/**");
    private static final OrRequestMatcher ANONYMOUS = new OrRequestMatcher(
            PATHS.matcher(HttpMethod.POST, "/api/v1/auth/register"),
            PATHS.matcher(HttpMethod.POST, "/api/v1/auth/login"));

    private final CsrfProtection csrf;
    private final AuthService auth;
    private final AuthSecurityErrors errors;

    public SessionSecurityFilter(CsrfProtection csrf, AuthService auth, AuthSecurityErrors errors) {
        this.csrf = csrf;
        this.auth = auth;
        this.errors = errors;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        try {
            authenticateRequest(request);
        } catch (AuthFailure failure) {
            errors.commence(request, response, failure);
            return;
        }
        chain.doFilter(request, response);
    }

    private void authenticateRequest(HttpServletRequest request) {
        if (!API.matches(request)) return;
        boolean issuance = ISSUANCE.matches(request);
        boolean captcha = CAPTCHA.matches(request);
        boolean write = CsrfFilter.DEFAULT_CSRF_MATCHER.matches(request);
        if (issuance || captcha || write) csrf.requireOrigin(request);
        if (captcha) return;
        if (ANONYMOUS.matches(request)) {
            var anonymous = auth.findAnonymous(csrf.anonymousCredential(request));
            csrf.requireToken(request, anonymous == null ? null : anonymous.csrfToken());
            request.setAttribute(ANONYMOUS_SESSION_ATTRIBUTE, anonymous);
            return;
        }
        // 交由控制器处理匿名签发和非法 scope，不因已有 Cookie 提前判定失败。
        if (issuance && !isSessionIssuance(request)) return;

        var session = auth.authenticate(csrf.credential(request));
        requireTarget(request, session.sessionId().toString(), ME.matches(request));
        if (write) csrf.requireToken(request, session.csrfToken());

        var context = SecurityContextHolder.createEmptyContext();
        context.setAuthentication(UsernamePasswordAuthenticationToken.authenticated(session, null, List.of()));
        SecurityContextHolder.setContext(context);
    }

    private static boolean isSessionIssuance(HttpServletRequest request) {
        String[] scopes = request.getParameterValues("scope");
        return request.getParameterMap().size() == 1
                && scopes != null && scopes.length == 1 && "session".equals(scopes[0]);
    }

    private static void requireTarget(HttpServletRequest request, String current, boolean optional) {
        var targets = request.getHeaders(SESSION_HEADER);
        if (!targets.hasMoreElements()) {
            if (optional) return;
            throw new AuthFailure(INVALID_REQUEST);
        }
        String target = targets.nextElement();
        if (targets.hasMoreElements() || !SESSION_ID.matcher(target).matches()) {
            throw new AuthFailure(INVALID_REQUEST);
        }
        if (!current.equals(target)) throw new AuthFailure(AUTH_SESSION_CHANGED);
    }
}
