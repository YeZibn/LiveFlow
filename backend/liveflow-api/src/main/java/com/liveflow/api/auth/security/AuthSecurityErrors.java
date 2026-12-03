package com.liveflow.api.auth.security;

import com.liveflow.api.auth.AuthHttpError;
import com.liveflow.core.auth.AuthFailure;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.AuthenticationException;
import org.springframework.security.web.AuthenticationEntryPoint;
import org.springframework.security.web.access.AccessDeniedHandler;
import org.springframework.security.web.csrf.CsrfException;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import static com.liveflow.core.auth.AuthFailure.Code.*;

/** 在 MVC 之前为会话或 CSRF 校验失败写出统一认证错误。 */
@Component
public class AuthSecurityErrors implements AuthenticationEntryPoint, AccessDeniedHandler {

    private final JsonMapper json;
    private final Counter dependencyUnavailable;

    /** @param json 应用统一配置的 JSON 序列化器
     *  @param meters 与 MVC 错误处理共享的指标注册表 */
    public AuthSecurityErrors(JsonMapper json, MeterRegistry meters) {
        this.json = json;
        dependencyUnavailable = meters.counter("liveflow.auth.dependency.unavailable");
    }

    /**
     * 写出认证失败响应。
     * @param request 当前 HTTP 请求
     * @param response 写入状态、响应头与错误正文的目标
     * @param exception Spring Security 捕获的认证失败
     * @throws IOException 响应无法写入时抛出
     */
    @Override
    public void commence(HttpServletRequest request, HttpServletResponse response, AuthenticationException exception)
            throws IOException {
        write(response, exception instanceof AuthFailure failure ? failure.code() : AUTH_REQUIRED);
    }

    /**
     * 区分 CSRF 拒绝与一般访问拒绝。
     * @param request 当前 HTTP 请求
     * @param response HTTP 响应
     * @param exception 校验失败的原因
     * @throws IOException 响应无法写入时抛出
     */
    @Override
    public void handle(HttpServletRequest request, HttpServletResponse response, AccessDeniedException exception)
            throws IOException {
        if (exception instanceof CsrfException) {
            write(response, AUTH_CSRF_INVALID);
        } else {
            response.setStatus(HttpServletResponse.SC_FORBIDDEN);
        }
    }

    /**
     * 在进入 MVC 之前写出与控制器一致的认证错误正文。
     * @param response 供安全过滤链直接写入的 HTTP 响应
     * @param code 已识别的公开认证错误码
     * @throws IOException 无法写入响应流
     */
    private void write(HttpServletResponse response, AuthFailure.Code code) throws IOException {
        if (code == AUTH_SERVICE_UNAVAILABLE) dependencyUnavailable.increment();
        response.setStatus(AuthHttpError.status(code).value());
        response.setHeader(HttpHeaders.CACHE_CONTROL, "no-store");
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setCharacterEncoding("UTF-8");
        json.writeValue(response.getOutputStream(), AuthHttpError.from(code));
    }
}
