package com.liveflow.core.auth.captcha;

import com.liveflow.core.auth.AuthFailure;

/** 算术验证码的业务用途，用于在校验时防止跨入口复用。 */
public enum CaptchaPurpose {
    LOGIN("login"),
    REGISTER("register");

    private final String value;

    CaptchaPurpose(String value) {
        this.value = value;
    }

    /** @return 对外协议与存储使用的稳定小写标识 */
    public String value() {
        return value;
    }

    /**
     * 解析协议传入的用途枚举。
     * @param raw 原始查询参数值
     * @return 对应的用途枚举
     * @throws AuthFailure 缺失或不在允许值集合内
     */
    public static CaptchaPurpose parse(String raw) {
        if ("login".equals(raw)) {
            return LOGIN;
        }
        if ("register".equals(raw)) {
            return REGISTER;
        }
        throw new AuthFailure(AuthFailure.Code.INVALID_REQUEST);
    }
}
