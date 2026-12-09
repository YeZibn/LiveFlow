package com.liveflow.api.auth.http;

/**
 * 浏览器提交的登录请求。
 *
 * <p>该对象只负责承接 HTTP 请求数据。
 * 用户名格式和密码输入边界由核心层统一校验，
 * 避免 API 层与核心层维护两套规则。
 *
 * @param username 用户输入的用户名，保留原始大小写
 * @param password 用户输入的原始密码
 * @param captchaId 登录验证码 ID
 * @param captchaAnswer 用户填写的验证码答案
 */
public record LoginRequest(String username, String password, String captchaId, String captchaAnswer) {
    /**
     * record 默认生成的 toString() 会包含所有字段。
     *
     * <p>这里隐藏密码，降低请求对象被误写入日志时泄漏密码的风险。
     * 用户名仍会显示，因此日志中也应谨慎记录整个请求对象。
     *
     * @return 不包含密码原文的字符串
     */
    @Override
    public String toString() {
        return "LoginRequest[username=" + username + ", password=redacted]";
    }
}
