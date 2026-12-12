package com.liveflow.api.auth.config;

import com.liveflow.api.auth.filter.AuthRequestFilter;

import com.liveflow.core.auth.session.service.SessionService;
import com.liveflow.core.auth.session.persistence.SessionRepository;
import java.util.ArrayList;
import java.util.List;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.cors.UrlBasedCorsConfigurationSource;
import org.springframework.web.filter.CorsFilter;

/**
 * 装配认证相关的 HTTP 组件。
 *
 * <p>请求先经过 CORS 过滤器，再经过认证请求过滤器，最后才到达 Controller。
 * 未启用 Redis 时，SessionService 不会被创建；应用仍可提供健康检查，
 * 但需要会话的请求会返回 503，而不是绕过校验。
 */
@Configuration(proxyBeanMethods = false)
public class AuthHttpConfiguration {
    /**
     * 只有实际装配了会话仓储时才提供会话用例。
     * 仓储接口位于 core，Redis 实现位于 infrastructure；这里负责把两者组装起来。
     *
     * @param store 当前启用的会话存储实现
     * @return 使用该存储的会话服务
     */
    @Bean
    @ConditionalOnBean(SessionRepository.class)
    SessionService sessionService(SessionRepository store) {
        return new SessionService(store);
    }

    /**
     * 配置浏览器跨源访问规则，处理可信来源的请求和 OPTIONS 预检。
     * CORS 约束浏览器的跨源访问，不是对调用方的身份认证。
     * @param allowedOrigins 英文逗号分隔的可信来源，空值表示不允许跨源访问
     * @return 已设置执行顺序的 CORS 过滤器
     */
    @Bean
    public FilterRegistrationBean<CorsFilter> corsFilterRegistration(
            @Value("${liveflow.auth.allowed-origins:}") String allowedOrigins) {
        CorsConfiguration cors = new CorsConfiguration();
        // 只允许明确列出的完整来源，不允许通配符或自动信任子域名。
        List<String> origins = new ArrayList<>();
        for (String rawOrigin : allowedOrigins.split(",")) {
            String origin = rawOrigin.trim();
            if (!origin.isEmpty()) {
                origins.add(origin);
            }
        }
        for (String origin : origins) {
            if (origin.contains("*")) {
                throw new IllegalArgumentException("认证 CORS 来源不允许通配符");
            }
        }
        // 来源由协议、主机和端口组成；精确匹配，空列表不会信任任何跨源站点。
        cors.setAllowedOrigins(origins);
        cors.setAllowedMethods(List.of("GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"));
        cors.setAllowedHeaders(List.of("Content-Type", "X-Requested-By", "X-CSRF-TOKEN", "X-Session-Id"));
        // 允许可信前端通过浏览器携带 Cookie；不能与通配符来源搭配。
        cors.setAllowCredentials(true);
        // 浏览器可缓存成功的预检结果，单位为秒；不是 Session 的有效期。
        cors.setMaxAge(600L);
        UrlBasedCorsConfigurationSource source = new UrlBasedCorsConfigurationSource();
        // 所有路径使用同一套跨源规则，后续新增路径时也不会默认放开跨源。
        source.registerCorsConfiguration("/**", cors);
        FilterRegistrationBean<CorsFilter> registration = new FilterRegistrationBean<>(new CorsFilter(source));
        // 数值越小越先执行：预检应在下面的认证过滤器之前完成。
        registration.setOrder(-200);
        return registration;
    }

    /**
     * 注册会话和 CSRF 校验过滤器。
     *
     * @param sessions 可延迟获取的会话服务；未配置会话仓储时允许为空
     * @param cookieName 浏览器存放会话凭证的 Cookie 名称
     * @return 已设置执行顺序的认证过滤器
     */
    @Bean
    FilterRegistrationBean<AuthRequestFilter> authRequestFilterRegistration(
            ObjectProvider<SessionService> sessions,
            @Value("${liveflow.auth.session-cookie-name:__Host-lf_session}") String cookieName) {
        // ObjectProvider 延迟查找服务：未启用 Redis 时仍能启动，实际鉴权时才返回 503。
        AuthRequestFilter filter = new AuthRequestFilter(sessions::getIfAvailable, cookieName);
        FilterRegistrationBean<AuthRequestFilter> registration = new FilterRegistrationBean<>(filter);
        registration.setOrder(-100);
        return registration;
    }
}
