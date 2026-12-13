package com.liveflow.core.auth.account.policy;

import com.liveflow.core.auth.account.exception.AccountFailure;

import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;

/** 分别校验新设密码的复杂度和凭证核对时的输入上限。 */
public final class PasswordPolicy {
    /** 注册时执行的新密码规则。 */
    private static final Pattern NEW_PASSWORD =
            Pattern.compile("(?=.*[A-Z])(?=.*[a-z])(?=.*[0-9])(?=.*[^A-Za-z0-9])[!-~]{10,25}");
    /** 核验前允许的密码字节上限。 */
    private static final int MAX_CREDENTIAL_BYTES = 256;

    /** 仅提供静态规则，无需创建持有状态的实例。 */
    private PasswordPolicy() {}

    /**
     * 新密码使用 10–25 个 ASCII 可见字符，须同时含大小写字母、数字和标点。
     * @param password 用户新设置的原始密码
     * @throws AccountFailure 密码缺失或不符合复杂度要求
     */
    public static void validateNewPassword(String password) {
        if (password == null || !NEW_PASSWORD.matcher(password).matches()) {
            throw new AccountFailure(AccountFailure.Code.INVALID_REQUEST);
        }
    }

    /**
     * 凭证核对接受非空输入，以上限 256 个 UTF-8 字节做校验。
     * @param password 本次用于核对的原始密码
     * @throws AccountFailure 密码缺失、为空或超过字节上限
     */
    public static void validateCredential(String password) {
        // 先用字符长度排除明显超限的输入，再计算实际 UTF-8 字节数。
        if (password == null || password.isEmpty() || password.length() > MAX_CREDENTIAL_BYTES
                || password.getBytes(StandardCharsets.UTF_8).length > MAX_CREDENTIAL_BYTES) {
            throw new AccountFailure(AccountFailure.Code.INVALID_REQUEST);
        }
    }
}
