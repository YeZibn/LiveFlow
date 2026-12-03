package com.liveflow.core.auth.service;

import com.liveflow.core.auth.AuthFailure;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HexFormat;
import java.util.regex.Pattern;

import static com.liveflow.core.auth.AuthFailure.Code.*;

/** 账号字段仅用于定位，摘要匹配才能证明凭证归属。 */
record SessionCredential(long userId, String value) {

    private static final SecureRandom RANDOM = new SecureRandom();
    // 32 字节的无填充 Base64URL 最后一位有两个未使用的低位，规范编码将它们置零。
    private static final String RANDOM_FORMAT = "[A-Za-z0-9_-]{42}[AEIMQUYcgkosw048]";
    private static final Pattern FORMAT = Pattern.compile("s1\\.([1-9][0-9]{0,18})\\." + RANDOM_FORMAT);
    private static final Pattern ANONYMOUS_FORMAT = Pattern.compile("p1\\." + RANDOM_FORMAT);

    static SessionCredential issue(long userId) {
        return new SessionCredential(userId, "s1." + userId + "." + randomValue());
    }

    static String randomValue() {
        byte[] secret = new byte[32];
        RANDOM.nextBytes(secret);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(secret);
    }

    static boolean isAnonymous(String value) {
        return value != null && ANONYMOUS_FORMAT.matcher(value).matches();
    }

    static SessionCredential parse(String value) {
        if (value == null || value.isEmpty()) {
            throw new AuthFailure(AUTH_REQUIRED);
        }
        var matcher = FORMAT.matcher(value);
        if (!matcher.matches()) {
            throw new AuthFailure(AUTH_SESSION_INACTIVE);
        }
        try {
            return new SessionCredential(Long.parseLong(matcher.group(1)), value);
        } catch (NumberFormatException ex) {
            throw new AuthFailure(AUTH_SESSION_INACTIVE);
        }
    }

    /**
     * 计算完整凭证的 SHA-256，只将摘要交给会话存储。
     * @return 小写十六进制摘要
     * @throws IllegalStateException 当前运行时无法提供 SHA-256
     */
    String digest() {
        return digest(value);
    }

    static String digest(String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.US_ASCII)));
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("当前 JDK 缺少 SHA-256", ex);
        }
    }

    @Override
    public String toString() {
        return "SessionCredential[redacted]";
    }
}
