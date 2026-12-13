package com.liveflow.api.auth.dto;

/**
 * 登录成功后返回给浏览器的账号信息。
 *
 * <p>sessionId 用于标识页面当前使用的登录会话，后续写请求需要通过
 * X-Session-Id 提交，服务端据此判断页面是否仍在操作预期的账号。
 * sessionId 不是登录凭证，不能单独用于认证。
 *
 * <p>会话凭证仅通过 HttpOnly Cookie 交付。页面刷新后可通过
 * GET /api/v1/auth/csrf?scope=session 重新获取会话标识和 CSRF Token。
 *
 * @param userId 账号 ID
 * @param username 保留大小写的用户名
 * @param sessionId 本次登录的会话标识
 * @param csrfToken 后续写请求通过 X-CSRF-TOKEN 提交的令牌
 */
public record LoginResponse(long userId, String username, String sessionId, String csrfToken) {
    /** 避免日志打印登录响应时泄露 CSRF Token。 */
    @Override
    public String toString() {
        return "LoginResponse[userId=" + userId + ", username=" + username + ", sessionId=" + sessionId + "]";
    }
}
