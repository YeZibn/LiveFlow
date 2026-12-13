package com.liveflow.core.room.ticket.model;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HexFormat;
import java.util.regex.Pattern;

/** 客户端持有的房间连接凭证；用户、会话和房间由服务端的绑定信息确定。 */
public final class RoomTicket {
    /** 生成不可预测的随机值。 */
    private static final SecureRandom RANDOM = new SecureRandom();
    // 32 字节随机数的无填充 Base64URL 编码；末位未使用的两个比特必须为零。
    /** 校验规范输入格式，拒绝同一标识的非规范表示。 */
    private static final Pattern FORMAT = Pattern.compile("[A-Za-z0-9_-]{42}[AEIMQUYcgkosw048]");

    /** 票据原文，仅在签发响应和兑换时使用。 */
    private final String value;

    /** 仅供生成和严格解析路径调用，保存规范编码的票据原文。 */
    private RoomTicket(String value) {
        this.value = value;
    }

    /** 生成一张具有 32 字节随机值的新 Ticket。 */
    public static RoomTicket issue() {
        byte[] bytes = new byte[32];
        RANDOM.nextBytes(bytes);
        return new RoomTicket(Base64.getUrlEncoder().withoutPadding().encodeToString(bytes));
    }

    /** 校验客户端提交的 Ticket 格式。 */
    public static RoomTicket parse(String value) {
        if (value == null || !FORMAT.matcher(value).matches()) {
            throw new IllegalArgumentException("Ticket 格式无效");
        }
        return new RoomTicket(value);
    }

    /** 返回用于交付客户端的 Ticket 原文。 */
    public String value() {
        return value;
    }

    /** 返回 Ticket 原文的 SHA-256 小写十六进制摘要，供服务端存储使用。 */
    public String digest() {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.US_ASCII));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("当前 JDK 缺少 SHA-256", failure);
        }
    }

    /** 日志和调试输出不暴露 Ticket 原文。 */
    @Override
    public String toString() {
        return "RoomTicket[redacted]";
    }
}
