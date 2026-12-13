package com.liveflow.core.auth.account.exception;

/** 账号用例的失败类型，供后续入口统一映射。 */
public final class AccountFailure extends RuntimeException {

    /** 区分输入、唯一性、凭证和存储失败。 */
    public enum Code {
        /** 用户名或密码输入违反用例规则。 */
        INVALID_REQUEST,
        /** 原样用户名已被占用。 */
        USERNAME_ALREADY_EXISTS,
        /** 账号不存在或密码比对失败。 */
        INVALID_CREDENTIALS,
        /** 无法确认账号存储的读写结果。 */
        STORAGE_UNAVAILABLE
    }

    /** 供调用方分类处理的错误码。 */
    private final Code code;

    /** @param code 可供调用方识别的失败分类 */
    public AccountFailure(Code code) {
        super(code.name());
        this.code = code;
    }

    /** @return 账号用例失败分类 */
    public Code code() {
        return code;
    }
}
