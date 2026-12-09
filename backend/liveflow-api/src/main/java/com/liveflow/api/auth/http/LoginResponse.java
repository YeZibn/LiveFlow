package com.liveflow.api.auth.http;

/**
 * 登录成功后返回给浏览器的账号信息。
 *
 * <p>sessionId 用于标识页面当前使用的登录会话，后续写请求需要通过
 * X-Session-Id 提交，服务端据此判断页面是否仍在操作预期的账号。
 * sessionId 不是登录凭证，不能单独用于认证。
 *
 * <p>会话凭证由后续登录接口通过 HttpOnly Cookie 交给浏览器，
 * 不放入此响应；CSRF Token 通过认证态 Token 接口获取。
 *
 * @param userId 账号 ID
 * @param username 保留大小写的用户名
 * @param sessionId 本次登录的会话标识
 */
public record LoginResponse(long userId, String username, String sessionId) {
}
