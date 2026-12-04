package com.liveflow.core.room.message;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.util.HexFormat;
import java.util.UUID;

/** 弹幕正式事件、预约和回执共用的领域契约。 */
public final class RoomEvents {
    public static final long MAX_SEQUENCE = Long.MAX_VALUE - 1;
    public static final int ACCEPT_SECONDS = 720;
    public static final int RECEIPT_SECONDS = 1800;
    public static final DateTimeFormatter UTC_MILLIS = new DateTimeFormatterBuilder().appendInstant(3).toFormatter();

    private RoomEvents() {}

    /**
     * @param userId 当前认证账号 ID
     * @param sessionId 已验证的会话 UUID
     * @param roomId 已校验的房间 UUID
     */
    public record Scope(long userId, UUID sessionId, String roomId) {}

    /**
     * @param submissionId 当前预约的公开查询 UUID
     * @param admittedAt 从 Redis 读取的首次许可时间
     * @param messageId 预约时预生成的正式消息 UUID
     * @param roomSeq 房间内递增序号，Broker 确认前可为空
     * @param sentAt 正式受理 UTC 毫秒时间，Broker 确认前可为空
     */
    public record Queued(UUID submissionId, Instant admittedAt, UUID messageId, String roomSeq, String sentAt) {
        public Queued(UUID submissionId, Instant admittedAt, UUID messageId) {
            this(submissionId, admittedAt, messageId, null, null);
        }

        /** @return 补齐序号与受理时间后的已确认结果 */
        public Queued withAccepted(String assignedSeq, String assignedSentAt) {
            return new Queued(submissionId, admittedAt, messageId, assignedSeq, assignedSentAt);
        }

        /** @return 预约回执的绝对查询截止 */
        public Instant receiptExpiresAt() {
            return admittedAt.plusSeconds(RECEIPT_SECONDS);
        }
    }

    /**
     * @param schemaVersion Kafka 正式事件契约版本
     * @param roomId 房间 UUID，与记录键相同
     * @param roomSeq 同房间递增的十进制序号
     * @param messageId 预约时生成的全局唯一 UUID
     * @param userId 内部持久化的十进制账号标识
     * @param senderName 首次许可时的显示名快照
     * @param content 规范化的单行正文
     * @param sentAt 正式受理的 UTC 毫秒字符串
     */
    public record Accepted(int schemaVersion, String roomId, String roomSeq, UUID messageId,
            String userId, String senderName, String content, String sentAt) {}

    /**
     * @param schemaVersion 回执结构版本
     * @param submissionId 预约公开 UUID
     * @param roomId 回执作用域中的房间 UUID
     * @param userId 回执作用域中的十进制账号标识
     * @param sessionId 回执作用域中的会话 UUID
     * @param status pending 或 accepted
     * @param messageId 预生成或已确认的正式消息 UUID
     * @param roomSeq 已确认时的正式序号，pending 时为空
     * @param sentAt 已确认时的 UTC 毫秒时间，pending 时为空
     * @param code 保留的拒绝原因字段，现行直写路径为空
     * @param expiresAt 自本次预约首次许可起计算的绝对截止
     */
    public record Receipt(int schemaVersion, UUID submissionId, String roomId, String userId, UUID sessionId,
            String status, UUID messageId, String roomSeq, String sentAt, String code, String expiresAt) {}

    /**
     * @param roomSeq 房间内的十进制序号
     * @param messageId 用于复用或去重的正式消息 UUID
     * @param senderName 接收方可见的显示名快照
     * @param content 公开的纯文本正文
     * @param sentAt 供浏览器转换当地时间的 UTC 毫秒字符串
     */
    public record Message(String roomSeq, UUID messageId, String senderName, String content, String sentAt) {}

    /**
     * @param content 已规范化的正文
     * @return UTF-8 正文的 SHA-256 小写十六进制摘要
     */
    public static String hash(String content) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(content.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("当前 JDK 缺少 SHA-256", impossible);
        }
    }
}
