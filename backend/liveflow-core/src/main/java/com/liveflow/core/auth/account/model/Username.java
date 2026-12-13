package com.liveflow.core.auth.account.model;

import com.liveflow.core.auth.account.exception.AccountFailure;

import java.util.regex.Pattern;

/**
 * 已通过格式校验的用户名，原样参与存储、查询和唯一性判断。
 * @param value 3–32 个字符，首字符为 ASCII 字母或数字，后续允许下划线
 */
public record Username(String value) {
    /** 校验规范输入格式，拒绝同一标识的非规范表示。 */
    private static final Pattern FORMAT = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_]{2,31}");

    /**
     * 校验原始输入并保存原拼写。
     * @throws AccountFailure 用户名缺失或格式无效
     */
    public Username {
        if (value == null || !FORMAT.matcher(value).matches()) {
            throw new AccountFailure(AccountFailure.Code.INVALID_REQUEST);
        }
    }
}
