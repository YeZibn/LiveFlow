package com.liveflow.core.auth.captcha.model;

/** 验证码用途，签发和提交时的用途必须一致。 */
public enum CaptchaPurpose {
    /** 登录验证码。 */
    LOGIN,
    /** 注册验证码。 */
    REGISTER
}
