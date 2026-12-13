package com.liveflow.api.auth.controller;

import com.liveflow.api.auth.dto.LoginRequest;
import com.liveflow.api.auth.dto.LoginResponse;
import com.liveflow.api.auth.exception.CaptchaInvalidException;

import com.liveflow.core.auth.account.exception.AccountFailure;
import com.liveflow.core.auth.account.model.Username;
import com.liveflow.core.auth.account.policy.PasswordPolicy;
import com.liveflow.core.auth.captcha.model.CaptchaPurpose;
import com.liveflow.core.auth.captcha.service.CaptchaService;
import com.liveflow.core.auth.login.service.LoginService;
import com.liveflow.core.auth.ratelimit.service.LoginRateLimitService;
import com.liveflow.core.auth.session.service.SessionService;
import com.liveflow.core.auth.session.exception.SessionFailure;
import java.time.Duration;
import java.time.Instant;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseCookie;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * 登录 HTTP 接口：接收请求，调用登录用例，设置会话 Cookie 并返回账号摘要。
 * 账号密码核对和会话签发由核心层负责。
 */
@RestController
@RequestMapping("/api/v1/auth")
@Profile("mysql & redis")
public class LoginController {
    /** 编排登录校验与新会话签发。 */
    private final LoginService loginService;
    /** 消费并校验登录用途的验证码。 */
    private final CaptchaService captchaService;
    /** 验证码通过后按账号申请登录额度。 */
    private final LoginRateLimitService loginRateLimitService;
    /** 与认证过滤器读取 Cookie 使用同一个配置。 */
    private final String cookieName;
    /** 生产环境为 true；本地 HTTP 联调可显式设置为 false。 */
    private final boolean secureCookie;

    /**
     * @param loginService 账号密码核对和会话签发用例
     * @param captchaService 验证码用例
     * @param loginRateLimitService 登录账号限流服务
     * @param cookieName 会话 Cookie 名称
     * @param secureCookie 是否要求 Cookie 通过 HTTPS 传输
     */
    public LoginController(LoginService loginService, CaptchaService captchaService,
            LoginRateLimitService loginRateLimitService,
            @Value("${liveflow.auth.session-cookie-name:__Host-lf_session}") String cookieName,
            @Value("${liveflow.auth.session-cookie-secure:true}") boolean secureCookie) {
        this.loginService = loginService;
        this.captchaService = captchaService;
        this.loginRateLimitService = loginRateLimitService;
        this.cookieName = cookieName;
        this.secureCookie = secureCookie;
        // 浏览器要求 __Host- 前缀 Cookie 必须设置 Secure。
        if (cookieName.startsWith("__Host-") && !secureCookie) {
            throw new IllegalArgumentException("__Host- 会话 Cookie 必须启用 Secure");
        }
    }

    /**
     * 使用用户名和密码登录。
     *
     * <p>请求到达这里之前，过滤器会检查 JSON、固定请求头与跨源规则。
     * 只有会话存储确认写入成功，才设置 Cookie 并返回账号信息。
     *
     * @param request 用户提交的用户名和密码
     * @return 账号摘要、会话 ID、CSRF Token 和包含浏览器凭证的 Set-Cookie 响应头
     */
    @PostMapping(value = "/login", consumes = MediaType.APPLICATION_JSON_VALUE,
            produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<LoginResponse> login(@RequestBody LoginRequest request) {
        // 先复用核心规则检查输入，格式错误时不消费验证码或限流额度。
        Username username = new Username(request.username());
        PasswordPolicy.validateCredential(request.password());
        // 格式合法的答案会在 Redis 中一次性消费；无效时不执行密码哈希或创建会话。
        // 校验通过后，即使后续密码错误，也需要重新获取验证码。
        if (!captchaService.verify(CaptchaPurpose.LOGIN, request.captchaId(), request.captchaAnswer())) {
            throw new CaptchaInvalidException();
        }
        // 验证码通过后才申请额度，超限或存储故障时不执行密码校验。
        loginRateLimitService.check(username.value());
        // 核心层先核对密码，再签发会话；任一步失败都不会执行下面的 Cookie 设置。
        LoginService.LoginResult result = loginService.login(username.value(), request.password());
        SessionService.IssuedSession issuedSession = result.issuedSession();

        // 会话采用绝对截止时间；Cookie 剩余寿命按同一截止时间计算。
        Duration remaining = Duration.between(Instant.now(), issuedSession.session().expiresAt());
        if (remaining.isNegative()) {
            remaining = Duration.ZERO;
        }
        ResponseCookie cookie = ResponseCookie.from(cookieName, issuedSession.credential().value())
                // HttpOnly 阻止 JavaScript 直接读取 Cookie，Secure 要求通过 HTTPS 传输。
                .httpOnly(true)
                .secure(secureCookie)
                // __Host- Cookie 要求 Path=/ 且不得设置 Domain。
                .path("/")
                // 此配置面向同站部署，跨站部署需要重新设计 Cookie 策略。
                .sameSite("Lax")
                .maxAge(remaining)
                .build();

        // 页面保存 sessionId 和 csrfToken 用于后续写请求校验；会话凭证只通过 Cookie 交付。
        LoginResponse response = new LoginResponse(result.account().id(), result.account().username().value(),
                issuedSession.session().sessionId().toString(), issuedSession.session().csrfToken());
        return ResponseEntity.ok()
                .header(HttpHeaders.SET_COOKIE, cookie.toString())
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(response);
    }

    /**
     * 将账号用例错误映射为 HTTP 错误；账号不存在与密码错误使用相同错误码。
     * @param failure 账号用例异常
     * @return 状态码与可供客户端识别的错误码
     */
    @ExceptionHandler(AccountFailure.class)
    public ResponseEntity<ErrorResponse> handleAccountFailure(AccountFailure failure) {
        HttpStatus status = switch (failure.code()) {
            case INVALID_REQUEST -> HttpStatus.BAD_REQUEST;
            case INVALID_CREDENTIALS -> HttpStatus.UNAUTHORIZED;
            case STORAGE_UNAVAILABLE -> HttpStatus.SERVICE_UNAVAILABLE;
            // 登录本身不创建账号，但仍对账号错误枚举提供完整映射。
            case USERNAME_ALREADY_EXISTS -> HttpStatus.CONFLICT;
        };
        return error(status, failure.code().name());
    }

    /**
     * 会话存储不可用或写入结果不确定时返回 503，不返回 Cookie。
     * @param failure 会话用例异常
     * @return 状态码与可供客户端识别的错误码
     */
    @ExceptionHandler(SessionFailure.class)
    public ResponseEntity<ErrorResponse> handleSessionFailure(SessionFailure failure) {
        HttpStatus status = switch (failure.code()) {
            case AUTH_REQUIRED, AUTH_SESSION_INACTIVE -> HttpStatus.UNAUTHORIZED;
            case AUTH_SERVICE_UNAVAILABLE -> HttpStatus.SERVICE_UNAVAILABLE;
        };
        return error(status, failure.code().name());
    }

    /** 创建不可缓存的业务错误响应，不暴露底层异常或凭证。 */
    private ResponseEntity<ErrorResponse> error(HttpStatus status, String code) {
        return ResponseEntity.status(status)
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(new ErrorResponse(code));
    }

    /** @param code 客户端可识别的业务错误码 */
    public record ErrorResponse(String code) {}
}
