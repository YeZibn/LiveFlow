package com.liveflow.api.config;

import com.liveflow.api.auth.security.AuthSecurityErrors;
import com.liveflow.api.auth.security.CsrfProtection;
import com.liveflow.api.auth.security.SessionSecurityFilter;
import com.liveflow.core.auth.service.AuthService;
import jakarta.servlet.DispatcherType;
import org.springframework.boot.security.autoconfigure.actuate.web.servlet.EndpointRequest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.access.intercept.AuthorizationFilter;
import org.springframework.security.web.servlet.util.matcher.PathPatternRequestMatcher;
import org.springframework.security.web.util.matcher.AndRequestMatcher;
import org.springframework.security.web.util.matcher.DispatcherTypeRequestMatcher;

/**
 * 定义 LiveFlow 的 HTTP 请求授权规则。
 * WebSocket 协议升级前的 HTTP 握手也经过这条过滤链。
 */
@Configuration(proxyBeanMethods = false)
class SecurityConfiguration {

    /**
     * 构建并注册 Spring Security 过滤链。
     * 健康检查允许匿名访问，{@code local} profile 额外允许本地 WebSocket 测试端点的握手。
     * 认证接口根据凭证用途分别校验 CSRF 与 Redis 当前会话，其余请求由默认拒绝规则处理。
     *
     * @param http Spring Security 提供的 Web 安全构建器，用于声明授权规则
     * @param environment 当前 Spring 环境，用于判断 {@code local} profile 是否启用
     * @param csrf 按会话和用途校验 CSRF 凭证
     * @param auth 认证 Session Cookie
     * @param errors 过滤链共用的认证错误响应
     * @return 由 Spring Security 用于处理入站 HTTP 请求的过滤链
     * @throws Exception 配置授权规则或构建过滤链失败时抛出，应用无法完成启动
     */
    @Bean
    SecurityFilterChain securityFilterChain(HttpSecurity http, Environment environment,
            CsrfProtection csrf, AuthService auth, AuthSecurityErrors errors) throws Exception {
        // 当前登录由 Redis 会话决定，Servlet 会话无需保存认证状态或待恢复请求。
        return http.sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .requestCache(AbstractHttpConfigurer::disable)
                .logout(AbstractHttpConfigurer::disable)
                .csrf(AbstractHttpConfigurer::disable)
                .addFilterBefore(new SessionSecurityFilter(csrf, auth, errors), AuthorizationFilter.class)
                .exceptionHandling(exceptions -> exceptions.authenticationEntryPoint(errors).accessDeniedHandler(errors))
                .authorizeHttpRequests(authorize -> {
                    // 按 Actuator 端点 ID 匹配，管理端点的基础路径调整后仍能识别健康检查。
                    // 入口已完成会话与 CSRF 校验，仅放行该 POST 的内部响应重派发。
                    authorize.requestMatchers(new AndRequestMatcher(new DispatcherTypeRequestMatcher(DispatcherType.ASYNC),
                            PathPatternRequestMatcher.withDefaults().matcher(HttpMethod.POST,
                                    "/api/v1/rooms/{roomId}/messages"))).permitAll();
                    authorize.requestMatchers(EndpointRequest.to("health")).permitAll();
                    if (environment.matchesProfiles("local")) {
                        authorize.requestMatchers("/ws/smoke").permitAll();
                        // 指标需在本地 profile 下另外显式暴露，供压测和开发排查读取。
                        authorize.requestMatchers(EndpointRequest.to("metrics")).permitAll();
                    }
                    authorize.requestMatchers(HttpMethod.GET, "/api/v1/auth/csrf", "/api/v1/auth/captcha").permitAll()
                            .requestMatchers(HttpMethod.POST, "/api/v1/auth/register", "/api/v1/auth/login").permitAll()
                            .requestMatchers(HttpMethod.POST, "/api/v1/auth/logout").authenticated()
                            .requestMatchers(HttpMethod.GET, "/api/v1/auth/me").authenticated()
                            .requestMatchers(HttpMethod.GET, "/api/v1/users/me/profile").authenticated()
                            .requestMatchers(HttpMethod.PUT, "/api/v1/users/me/profile").authenticated()
                            .requestMatchers(HttpMethod.GET, "/api/v1/users/me/room").authenticated()
                            .requestMatchers(HttpMethod.GET, "/api/v1/rooms", "/api/v1/rooms/{roomId}",
                                    "/api/v1/rooms/{roomId}/messages",
                                    "/api/v1/rooms/{roomId}/messages/submissions/{submissionId}").authenticated()
                            .requestMatchers(HttpMethod.POST, "/api/v1/rooms", "/api/v1/rooms/{roomId}/ws-ticket",
                                    "/api/v1/rooms/{roomId}/messages").authenticated()
                            // HTTP 升级后先等待一次性票据，验票前连接不属于任何房间。
                            .requestMatchers(HttpMethod.GET, "/ws/rooms").permitAll()
                            .anyRequest().denyAll();
                }).build();
    }
}
