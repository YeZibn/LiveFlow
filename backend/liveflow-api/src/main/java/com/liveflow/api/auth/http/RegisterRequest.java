package com.liveflow.api.auth.http;

/**
 * 浏览器提交的注册请求。
 *
 * <p>该对象只负责接收 HTTP 请求中的数据。
 * 用户名和密码的具体规则由 AccountService 调用核心规则统一校验。
 *
 * @param username 用户设置的用户名，保留原始大小写
 * @param password 用户设置的原始密码
 * @param captchaId 注册验证码 ID
 * @param captchaAnswer 用户填写的验证码答案
 */
public record RegisterRequest(String username, String password, String captchaId, String captchaAnswer) {
    /**
     * 隐藏密码，避免请求对象被误写入日志时直接泄漏密码。
     * 用户名仍会显示，日志中也应谨慎记录整个请求对象。
     *
     * @return 不包含密码原文的字符串
     */
    @Override
    public String toString() {
        return "RegisterRequest[username=" + username + ", password=redacted]";
    }
}
