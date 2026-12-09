package com.liveflow.api.auth.http;

/**
 * 注册成功后返回给浏览器的账号信息。
 *
 * <p>注册只负责创建账号，不会自动登录，
 * 因此响应中没有 Session ID，也不会设置会话 Cookie。
 *
 * @param userId 数据库生成的账号 ID
 * @param username 保留原始大小写的用户名
 */
public record RegisterResponse(long userId, String username) {
}
