package com.liveflow.api.auth.security;

import com.liveflow.core.auth.AuthFailure;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Set;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseCookie;
import org.springframework.stereotype.Component;

import static com.liveflow.core.auth.AuthFailure.Code.AUTH_CSRF_INVALID;

/** 管理会话 Cookie，并在安全入口验证来源和请求头中的同步器令牌。 */
@Component
public final class CsrfProtection {
    private static final String HEADER = "X-CSRF-TOKEN";
    private static final int TOKEN_LENGTH = 43;
    private static final Set<String> LOOPBACK = Set.of("localhost", "127.0.0.1", "[::1]");
    private final boolean secure;
    private final Set<String> allowedOrigins;
    private final String preSessionCookie;
    private final String sessionCredentialCookie;
    private final Counter rejected;

    /**
     * @param environment 仅 local 环境可显式选择回环 HTTP Cookie
     * @param secureCookie 是否启用安全 Cookie
     * @param origins 逗号分隔的完整前端 Origin
     * @param meters 应用指标注册表
     */
    public CsrfProtection(Environment environment, @Value("${liveflow.auth.secure-cookie}") boolean secureCookie,
            @Value("${liveflow.auth.csrf.allowed-origins}") String origins, MeterRegistry meters) {
        boolean local = environment.matchesProfiles("local");
        secure = !local || secureCookie;
        String prefix = secure ? "__Host-" : "";
        preSessionCookie = prefix + "lf_pre";
        sessionCredentialCookie = prefix + "lf_session";
        allowedOrigins = Set.copyOf(Arrays.stream(origins.split(",", -1)).map(String::trim).toList());
        for (String value : allowedOrigins) {
            String normalized = originOf(value, local);
            if (!value.equals(normalized)) throw new IllegalArgumentException("CSRF Origin 配置必须是完整的受支持来源");
        }
        rejected = meters.counter("liveflow.auth.csrf.rejected");
    }

    /**
     * @param request 浏览器写请求或签发请求
     * @throws AuthFailure 来源头不可信或出现重复
     */
    public void requireOrigin(HttpServletRequest request) {
        String origin = singleHeader(request, HttpHeaders.ORIGIN);
        if (origin != null) {
            if (!allowedOrigins.contains(origin)) throw invalid();
            return;
        }
        String referer = singleHeader(request, HttpHeaders.REFERER);
        if (referer != null) {
            String source = originOf(referer, true);
            if (source == null || !allowedOrigins.contains(source)) throw invalid();
        }
    }

    /** 读取预会话凭证，重复的 Cookie 不参与校验。 */
    public String anonymousCredential(HttpServletRequest request) {
        return cookie(request, preSessionCookie);
    }

    public String anonymousCookie(String value, Instant expiresAt) {
        return setCookie(preSessionCookie, value, remaining(expiresAt));
    }

    public String clearAnonymous() {
        return setCookie(preSessionCookie, "", 0);
    }

    /** 比较本次请求的唯一令牌头与服务端已确认的会话令牌。 */
    public void requireToken(HttpServletRequest request, String expected) {
        String token = singleHeader(request, HEADER);
        if (expected == null || token == null || token.length() != TOKEN_LENGTH
                || !MessageDigest.isEqual(token.getBytes(StandardCharsets.UTF_8),
                        expected.getBytes(StandardCharsets.UTF_8))) {
            throw invalid();
        }
    }

    /** 签发绝对截止时间受服务器控制的 HttpOnly 凭证。 */
    public String credentialCookie(String value, Instant expiresAt) {
        return setCookie(sessionCredentialCookie, value, remaining(expiresAt));
    }

    /** 读取唯一的 Session Cookie。 */
    public String credential(HttpServletRequest request) {
        return cookie(request, sessionCredentialCookie);
    }

    private String singleHeader(HttpServletRequest request, String name) {
        var values = request.getHeaders(name);
        if (!values.hasMoreElements()) return null;
        String value = values.nextElement();
        if (values.hasMoreElements()) throw invalid();
        return value;
    }

    private AuthFailure invalid() {
        rejected.increment();
        return new AuthFailure(AUTH_CSRF_INVALID);
    }

    private String setCookie(String name, String value, long maxAge) {
        return ResponseCookie.from(name, value).httpOnly(true).secure(secure)
                .sameSite("Lax").path("/").maxAge(maxAge).build().toString();
    }

    private static long remaining(Instant expiresAt) {
        return Math.max(0, Duration.between(Instant.now(), expiresAt).toSeconds());
    }

    private static String cookie(HttpServletRequest request, String name) {
        Cookie[] cookies = request.getCookies();
        if (cookies == null) return null;
        String value = null;
        for (Cookie entry : cookies) {
            if (!name.equals(entry.getName())) continue;
            if (value != null) return null;
            value = entry.getValue();
        }
        return value;
    }

    private static String originOf(String value, boolean allowLoopbackHttp) {
        try {
            URI uri = URI.create(value);
            if (uri.getHost() == null || uri.getRawUserInfo() != null) return null;
            if (!"https".equals(uri.getScheme()) && !(allowLoopbackHttp && "http".equals(uri.getScheme())
                    && LOOPBACK.contains(uri.getHost()))) return null;
            return uri.getScheme() + "://" + uri.getRawAuthority();
        } catch (IllegalArgumentException invalid) {
            return null;
        }
    }
}
