package com.liveflow.core.auth.session.model;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HexFormat;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** 浏览器持有的认证凭证。账号 ID 用于定位，完整凭证的摘要用于验证归属。 */
public final class SessionCredential {
    /** 生成不可预测的随机值。 */
    private static final SecureRandom RANDOM = new SecureRandom();

    // 32 字节的无填充 Base64URL 编码为 43 位，末位的两个未使用位必须为零。
    /** 凭证随机部分的规范编码规则。 */
    private static final String RANDOM_FORMAT = "[A-Za-z0-9_-]{42}[AEIMQUYcgkosw048]";
    /** 校验规范输入格式，拒绝同一标识的非规范表示。 */
    private static final Pattern FORMAT = Pattern.compile("s1\\.([1-9][0-9]{0,18})\\." + RANDOM_FORMAT);

    /** 账号主键。 */
    private final long userId;
    /** 浏览器持有的完整凭证，禁止记录原文。 */
    private final String value;

    /** 保存账号定位信息和完整凭证，凭证原文不得写入日志。 */
    private SessionCredential(long userId, String value) {
        this.userId = userId;
        this.value = value;
    }

    /**
     * 为已通过身份核对的账号生成新凭证。
     * @param userId 正数账号 ID
     * @return 含独立随机值的凭证
     */
    public static SessionCredential issue(long userId) {
        if (userId <= 0) {
            throw new IllegalArgumentException("账号 ID 必须大于 0");
        }
        byte[] randomBytes = new byte[32];
        RANDOM.nextBytes(randomBytes);
        String randomValue = Base64.getUrlEncoder().withoutPadding().encodeToString(randomBytes);
        String credentialValue = "s1." + userId + "." + randomValue;
        return new SessionCredential(userId, credentialValue);
    }

    /**
     * 校验并解析浏览器提交的完整凭证。
     * @param value 完整凭证
     * @return 已验证格式的凭证
     * @throws IllegalArgumentException 凭证格式无效或账号 ID 越界
     */
    public static SessionCredential parse(String value) {
        if (value == null) {
            throw new IllegalArgumentException("凭证不能为空");
        }
        Matcher matcher = FORMAT.matcher(value);
        if (!matcher.matches()) {
            throw new IllegalArgumentException("凭证格式无效");
        }
        try {
            String userIdText = matcher.group(1);
            long userId = Long.parseLong(userIdText);
            return new SessionCredential(userId, value);
        } catch (NumberFormatException failure) {
            throw new IllegalArgumentException("凭证中的账号 ID 无效", failure);
        }
    }

    /** @return 完整凭证的 SHA-256 小写十六进制摘要 */
    public String digest() {
        try {
            MessageDigest messageDigest = MessageDigest.getInstance("SHA-256");
            byte[] credentialBytes = value.getBytes(StandardCharsets.US_ASCII);
            byte[] digestBytes = messageDigest.digest(credentialBytes);
            return HexFormat.of().formatHex(digestBytes);
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("当前 JDK 缺少 SHA-256", failure);
        }
    }

    /** @return 凭证所属账号 ID */
    public long userId() {
        return userId;
    }

    /** @return 用于交付给浏览器的完整凭证 */
    public String value() {
        return value;
    }

    /** @return 不含凭证原文的字符串表示 */
    @Override
    public String toString() {
        return "SessionCredential[redacted]";
    }
}
