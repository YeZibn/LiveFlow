package com.liveflow.api.auth.controller;

import com.liveflow.api.auth.security.CsrfProtection;
import com.liveflow.core.auth.AuthFailure;
import com.liveflow.core.auth.service.AuthService;
import com.liveflow.core.auth.session.AuthSessionStore.AnonymousSession;
import com.liveflow.core.auth.session.AuthSessionStore.Session;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Instant;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.util.MultiValueMap;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;

import static com.liveflow.api.auth.security.SessionSecurityFilter.ANONYMOUS_SESSION_ATTRIBUTE;

/** 认证 HTTP 入口。JSON 交付会话摘要，凭证通过 HttpOnly Cookie 交付。 */
@RestController
@RequestMapping("/api/v1/auth")
public class AuthController {

    private final AuthService auth;
    private final CsrfProtection csrf;
    private final Counter csrfIssuanceFailed;

    /**
     * @param auth 认证业务入口
     * @param csrf 读取与交付会话 Cookie
     * @param meters 应用指标注册表
     */
    public AuthController(AuthService auth, CsrfProtection csrf, MeterRegistry meters) {
        this.auth = auth;
        this.csrf = csrf;
        csrfIssuanceFailed = meters.counter("liveflow.auth.csrf.issuance.failed");
    }

    /**
     * 按请求用途初始化匿名凭证，或补领已确认会话的 CSRF。
     * @param query 只允许出现一次的 scope 枚举
     * @param request 包含对应的匿名预会话
     * @param session 由安全链确认的会话身份
     * @return 不缓存的令牌 JSON 及适用的 Set-Cookie
     * @throws AuthFailure 参数无效或无法确认补领资格
     */
    @GetMapping("/csrf")
    public ResponseEntity<CsrfResponse> csrf(@RequestParam MultiValueMap<String, String> query,
            HttpServletRequest request, @AuthenticationPrincipal Session session) {
        try {
            return issueCsrf(query, request, session);
        } catch (AuthFailure failure) {
            csrfIssuanceFailed.increment();
            throw failure;
        }
    }

    private ResponseEntity<CsrfResponse> issueCsrf(MultiValueMap<String, String> query, HttpServletRequest request, Session session) {
        var scope = query.get("scope");
        if (query.size() != 1 || scope == null || scope.size() != 1) {
            throw new AuthFailure(AuthFailure.Code.INVALID_REQUEST);
        }
        var response = ResponseEntity.ok().cacheControl(CacheControl.noStore());
        return switch (scope.getFirst()) {
            case "pre-auth" -> {
                var anonymous = auth.anonymousCsrf(csrf.anonymousCredential(request), request.getRemoteAddr());
                if (anonymous.cookie() != null) {
                    response.header(HttpHeaders.SET_COOKIE,
                            csrf.anonymousCookie(anonymous.cookie(), anonymous.session().expiresAt()));
                }
                yield response.body(new CsrfResponse(anonymous.session().csrfToken()));
            }
            case "session" -> response.body(new CsrfResponse(session.csrfToken()));
            default -> throw new AuthFailure(AuthFailure.Code.INVALID_REQUEST);
        };
    }

    /**
     * 创建账号并返回公开摘要。
     * @param body 含账号名和一份密码的 JSON 请求体
     * @param request 用于读取可信来源地址
     * @return 账号提交成功后的 201 响应
     * @throws AuthFailure 请求非法、账号重复或注册限流
     * @throws DataAccessException 账号存储不可用
     */
    @PostMapping(path = "/register", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<CurrentUserResponse> register(@RequestBody JsonNode body, HttpServletRequest request) {
        // 只接受两个明确的字符串字段，避免隐式类型转换或接收确认密码。
        if (!body.isObject() || body.size() != 2 || !body.path("username").isString()
                || !body.path("password").isString()) {
            throw new AuthFailure(AuthFailure.Code.INVALID_REQUEST);
        }
        var account = auth.register(body.get("username").asString(), body.get("password").asString(), request.getRemoteAddr());
        return ResponseEntity.status(HttpStatus.CREATED).cacheControl(CacheControl.noStore())
                .body(new CurrentUserResponse(Long.toString(account.id()), account.username()));
    }

    /** 登录并在提交成功后交付会话凭证。 */
    @PostMapping("/login")
    public ResponseEntity<SessionResponse> login(@RequestBody LoginRequest input, HttpServletRequest request,
            @RequestAttribute(ANONYMOUS_SESSION_ATTRIBUTE) AnonymousSession anonymous) {
        var credentials = auth.login(input.username(), input.password(), request.getRemoteAddr(), anonymous);
        var session = credentials.session();
        var response = ResponseEntity.ok().cacheControl(CacheControl.noStore())
                .header(HttpHeaders.SET_COOKIE, csrf.credentialCookie(credentials.cookie(), session.expiresAt()),
                        csrf.clearAnonymous());
        return response.body(summary(session, credentials.username()));
    }

    /** 原子撤销指定会话。浏览器 Cookie 随后由登录替换或自行过期。 */
    @PostMapping("/logout")
    public ResponseEntity<Void> logout(@RequestBody LogoutRequest input, HttpServletRequest request,
            @AuthenticationPrincipal Session session) {
        auth.logout(session, input.sessionId(), csrf.credential(request));
        return ResponseEntity.noContent().cacheControl(CacheControl.noStore()).build();
    }

    /** 以当前已认证的 Cookie 恢复页面身份。 */
    @GetMapping("/me")
    public ResponseEntity<SessionResponse> me(@AuthenticationPrincipal Session session) {
        var account = auth.currentUser(session.userId());
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(summary(session, account.username()));
    }

    private static SessionResponse summary(Session session, String username) {
        return new SessionResponse(Long.toString(session.userId()), username, session.sessionId(), session.expiresAt());
    }

    /**
     * 密码登录请求。
     * @param username 保留大小写的原始账号名
     * @param password 用户提交的密码，不显示在请求对象的字符串表示中
     */
    public record LoginRequest(String username, String password) {
        @Override
        public String toString() {
            return "LoginRequest[redacted]";
        }
    }

    /**
     * 定向退出请求。
     * @param sessionId 页面点击退出时持有的会话 ID
     */
    public record LogoutRequest(UUID sessionId) {}

    public record CsrfResponse(String token) {
        @Override
        public String toString() {
            return "CsrfResponse[redacted]";
        }
    }

    /** 页面可读取的会话摘要。 */
    public record SessionResponse(String userId, String username, UUID sessionId, Instant sessionExpiresAt) {}

    /**
     * 注册成功或当前账号查询返回的账号摘要。
     * @param userId 十进制字符串形式的账号 ID
     * @param username 保留原拼写的账号名
     */
    public record CurrentUserResponse(String userId, String username) {}
}
