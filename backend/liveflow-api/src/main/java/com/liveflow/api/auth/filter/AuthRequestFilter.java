package com.liveflow.api.auth.filter;

import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.exception.SessionFailure;
import com.liveflow.core.auth.session.service.SessionService;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import org.springframework.http.InvalidMediaTypeException;
import org.springframework.http.MediaType;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * 在请求进入业务接口前，检查登录前请求约束和认证态 CSRF Token。
 *
 * <p>本过滤器处理三类请求：获取认证态 Token、登录前请求、其他写请求。
 * 登录前没有 Session，因此依靠 JSON、自定义请求头和严格 CORS 的组合；
 * 登录后的写请求则要求 Cookie、Session ID 和会话内的随机 Token 一致。
 * CORS 检查由顺序更靠前的 CorsFilter 执行，不在本类中重复实现。
 *
 * <p>房间路径的 GET 和 HEAD 需要认证，其他安全方法直接放行；
 * 新增需要登录的读取接口时，仍须明确配置认证。
 */
public final class AuthRequestFilter extends OncePerRequestFilter {
    /** 只提供认证态 Token，不再提供匿名预会话 Token。 */
    private static final String CSRF_PATH = "/api/v1/auth/csrf";
    /** 尚未登录即可访问的业务入口；目前业务 Controller 尚未实现。 */
    private static final Set<String> PRE_AUTH_PATHS = Set.of("/api/v1/auth/login", "/api/v1/auth/register");
    /** 这些方法按 HTTP 语义不应修改业务状态；新增接口时须遵守此约定。 */
    private static final Set<String> SAFE_METHODS = Set.of("GET", "HEAD", "OPTIONS", "TRACE");
    /** 每次需要认证时延迟获取服务；未装配仓储时可能返回 null。 */
    private final Supplier<SessionService> sessionServiceSupplier;
    /** 生产和本地环境可使用不同 Cookie 名称，签发方也必须采用同一配置。 */
    private final String cookieName;

    /**
     * @param sessionServiceSupplier 会话服务的提供者
     * @param cookieName 承载浏览器会话凭证的 Cookie 名称
     */
    public AuthRequestFilter(Supplier<SessionService> sessionServiceSupplier, String cookieName) {
        this.sessionServiceSupplier = sessionServiceSupplier;
        this.cookieName = cookieName;
    }

    /**
     * 按方法与路径选择校验链；校验通过调用 chain.doFilter 交给下游，
     * 失败时写出响应并 return，阻止请求继续执行。
     */
    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String path = request.getServletPath();
        // 必须先于通用 GET 放行处理，否则会跳过 Token 接口的会话校验。
        if ("GET".equals(request.getMethod()) && CSRF_PATH.equals(path)) {
            issueCsrf(request, response);
            return;
        }
        // 房间读取也需要登录；安全方法无需 CSRF，但必须先验证会话 Cookie。
        if (("GET".equals(request.getMethod()) || "HEAD".equals(request.getMethod()))
                && ("/api/v1/rooms".equals(path) || path.startsWith("/api/v1/rooms/"))) {
            LoginSession session = authenticate(request, response);
            if (session == null) {
                return;
            }
            request.setAttribute(LoginSession.class.getName(), session);
            chain.doFilter(request, response);
            return;
        }
        // 普通安全方法不在此处做 CSRF 校验；这不代表接口已经完成权限校验。
        if (SAFE_METHODS.contains(request.getMethod())) {
            chain.doFilter(request, response);
            return;
        }
        if ("POST".equals(request.getMethod()) && PRE_AUTH_PATHS.contains(path)) {
            // 固定请求头不是秘密：它迫使跨源浏览器请求先通过严格的 CORS 预检。
            // 同时要求 JSON，避免服务端以后误接收可由普通跨站表单提交的数据类型。
            if (!"LiveFlow".equals(singleHeader(request, "X-Requested-By")) || !isJson(request)) {
                error(response, 403, "AUTH_PRE_REQUEST_INVALID");
                return;
            }
            chain.doFilter(request, response);
            return;
        }

        // 其余写请求先从 Cookie 找到当前会话；认证失败时方法已写入错误响应。
        LoginSession session = authenticate(request, response);
        if (session == null) {
            return;
        }
        // 页面携带自己认为的 Session ID，避免其他标签页切换账号后误用新 Cookie 写入。
        String requestedSession = singleHeader(request, "X-Session-Id");
        try {
            // 只接受标准、规范的小写 UUID 文本；缺失、多值或格式错误均视为无效请求。
            if (requestedSession == null || !UUID.fromString(requestedSession).toString().equals(requestedSession)) {
                throw new IllegalArgumentException();
            }
        } catch (IllegalArgumentException failure) {
            error(response, 400, "INVALID_REQUEST");
            return;
        }
        // 格式正确但与 Cookie 当前对应的会话不一致，提示客户端会话发生变化。
        if (!session.sessionId().toString().equals(requestedSession)) {
            error(response, 409, "AUTH_SESSION_CHANGED");
            return;
        }
        // 比对当前会话保存的随机 Token；isEqual 避免使用普通字符串逐字符提前退出。
        String supplied = singleHeader(request, "X-CSRF-TOKEN");
        if (supplied == null || !MessageDigest.isEqual(session.csrfToken().getBytes(StandardCharsets.UTF_8),
                supplied.getBytes(StandardCharsets.UTF_8))) {
            error(response, 403, "AUTH_CSRF_INVALID");
            return;
        }
        // 下游可以复用本次已核验的会话，不需要再次解析 Cookie。
        request.setAttribute(LoginSession.class.getName(), session);
        chain.doFilter(request, response);
    }

    /**
     * 校验 Cookie 后返回该会话绑定的 Token 和 Session ID。
     * 这里只读取既有会话，不负责创建会话或向浏览器设置 Cookie。
     */
    private void issueCsrf(HttpServletRequest request, HttpServletResponse response) throws IOException {
        String[] scopes = request.getParameterValues("scope");
        // 只接受一个 scope=session，拒绝缺参、重复参数、额外参数和旧的匿名 scope。
        if (request.getParameterMap().size() != 1 || scopes == null || scopes.length != 1
                || !"session".equals(scopes[0])) {
            error(response, 400, "INVALID_REQUEST");
            return;
        }
        LoginSession session = authenticate(request, response);
        if (session == null) {
            return;
        }
        // 响应包含敏感 Token，不允许浏览器或中间缓存保存。
        response.setHeader("Cache-Control", "no-store");
        response.setContentType("application/json");
        // Token 与 UUID 均由服务端生成，字符集不需要 JSON 转义。
        response.getWriter().write("{\"csrfToken\":\"" + session.csrfToken()
                + "\",\"sessionId\":\"" + session.sessionId() + "\"}");
    }

    /**
     * 提取会话 Cookie 并交给核心会话服务认证。
     *
     * @return 当前有效会话；失败时返回 null，并已向客户端写入对应错误
     */
    private LoginSession authenticate(HttpServletRequest request, HttpServletResponse response) throws IOException {
        String credential = null;
        if (request.getCookies() != null) {
            for (Cookie cookie : request.getCookies()) {
                if (cookieName.equals(cookie.getName())) {
                    // 同名 Cookie 多个时不能可靠判断客户端意图，直接拒绝。
                    if (credential != null) {
                        error(response, 401, "AUTH_SESSION_INACTIVE");
                        return null;
                    }
                    credential = cookie.getValue();
                }
            }
        }
        // 本地默认配置可能没有装配 Redis 会话仓储，此时拒绝受保护请求。
        SessionService sessionService = sessionServiceSupplier.get();
        if (sessionService == null) {
            error(response, 503, "AUTH_SERVICE_UNAVAILABLE");
            return null;
        }
        try {
            // 核心服务负责解析凭证、查当前会话并核对摘要和过期时间。
            return sessionService.authenticate(credential);
        } catch (SessionFailure failure) {
            // 凭证缺失或失效返回 401；存储故障返回 503，不能混同为用户未登录。
            int status = 401;
            if (failure.code() == SessionFailure.Code.AUTH_SERVICE_UNAVAILABLE) {
                status = 503;
            }
            error(response, status, failure.code().name());
            return null;
        }
    }

    /** 安全相关请求头必须恰好出现一次，缺失或多值时返回 null。 */
    private static String singleHeader(HttpServletRequest request, String name) {
        List<String> headerValues = Collections.list(request.getHeaders(name));
        if (headerValues.size() != 1) {
            return null;
        }
        return headerValues.getFirst();
    }

    /** 接受 application/json 及其合法参数，例如 charset=UTF-8；不接受 text/plain。 */
    private static boolean isJson(HttpServletRequest request) {
        String contentType = singleHeader(request, "Content-Type");
        if (contentType == null) {
            return false;
        }
        try {
            MediaType type = MediaType.parseMediaType(contentType);
            return "application".equalsIgnoreCase(type.getType()) && "json".equalsIgnoreCase(type.getSubtype());
        } catch (InvalidMediaTypeException failure) {
            return false;
        }
    }

    /** 返回简短、不可缓存的错误响应；不暴露凭证、Token 或内部异常细节。 */
    private static void error(HttpServletResponse response, int status, String code) throws IOException {
        response.setStatus(status);
        response.setHeader("Cache-Control", "no-store");
        response.setContentType("application/json");
        response.getWriter().write("{\"code\":\"" + code + "\"}");
    }
}
