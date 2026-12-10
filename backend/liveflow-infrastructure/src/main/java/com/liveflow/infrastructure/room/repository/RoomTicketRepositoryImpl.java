package com.liveflow.infrastructure.room.repository;

import com.liveflow.core.room.ticket.exception.RoomTicketStorageException;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import com.liveflow.core.room.ticket.persistence.RoomTicketRepository;
import com.liveflow.infrastructure.room.dao.RoomTicketRedis;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Repository;

/** Redis Ticket 仓储：构造摘要 Key、转换绑定数据并处理存储故障。 */
@Repository
@Profile("redis")
public class RoomTicketRepositoryImpl implements RoomTicketRepository {
    private static final String KEY_PREFIX = "liveflow:room:ticket:";
    /** SHA-256 的小写十六进制摘要为 64 个字符。 */
    private static final Pattern HASH_PATTERN = Pattern.compile("[0-9a-f]{64}");
    private final RoomTicketRedis roomTicketRedis;

    /** @param roomTicketRedis 执行 Ticket Redis 命令的组件 */
    public RoomTicketRepositoryImpl(RoomTicketRedis roomTicketRedis) {
        this.roomTicketRedis = Objects.requireNonNull(roomTicketRedis, "Ticket Redis 操作组件不能为空");
    }

    /** 保存摘要及绑定，Key 已存在时不覆盖。 */
    @Override
    public boolean save(String ticketHash, RoomTicketBinding binding, Duration ttl) {
        validateHash(ticketHash);
        Objects.requireNonNull(binding, "Ticket 绑定信息不能为空");
        validateTtl(ttl);
        // UUID 不包含分隔符；不在 Redis 中保存 Ticket 原文。
        String value = binding.userId() + "|" + binding.sessionId() + "|" + binding.roomId();
        Boolean saved;
        try {
            saved = roomTicketRedis.setIfAbsent(KEY_PREFIX + ticketHash, value, ttl);
        } catch (DataAccessException failure) {
            // Redis 可能已写入但响应丢失，不能向客户端确认签发成功。
            throw new RoomTicketStorageException("房间 Ticket 存储不可用", failure);
        }
        if (saved == null) {
            throw new RoomTicketStorageException("无法确认房间 Ticket 写入结果");
        }
        return saved;
    }

    /** 原子消费绑定；取出后即使数据损坏或后续认证失败也不能再次使用。 */
    @Override
    public RoomTicketBinding consume(String ticketHash) {
        validateHash(ticketHash);
        String value;
        try {
            value = roomTicketRedis.getAndDelete(KEY_PREFIX + ticketHash);
        } catch (DataAccessException failure) {
            // GETDEL 可能已执行但响应丢失，不能假定原 Ticket 仍可使用。
            throw new RoomTicketStorageException("房间 Ticket 存储不可用", failure);
        }
        if (value == null) {
            return null;
        }
        return parseBinding(value);
    }

    /** 还原 userId|sessionId|roomId；格式损坏单独按存储故障处理。 */
    private RoomTicketBinding parseBinding(String value) {
        // 保留末尾空字段，避免不完整记录被误当成完整数据。
        String[] parts = value.split("\\|", -1);
        if (parts.length != 3) {
            throw new RoomTicketStorageException("房间 Ticket 存储记录格式无效");
        }
        try {
            long userId = Long.parseLong(parts[0]);
            UUID sessionId = parseCanonicalUuid(parts[1]);
            UUID roomId = parseCanonicalUuid(parts[2]);
            return new RoomTicketBinding(userId, sessionId, roomId);
        } catch (IllegalArgumentException failure) {
            throw new RoomTicketStorageException("房间 Ticket 存储记录格式无效", failure);
        }
    }

    /** 写入时使用 UUID.toString；读取时拒绝简写和非小写格式。 */
    private UUID parseCanonicalUuid(String value) {
        UUID parsed = UUID.fromString(value);
        if (!parsed.toString().equals(value)) {
            throw new IllegalArgumentException("UUID 格式无效");
        }
        return parsed;
    }

    /** 仓储只接受规范的 SHA-256 小写十六进制摘要。 */
    private void validateHash(String ticketHash) {
        if (ticketHash == null || !HASH_PATTERN.matcher(ticketHash).matches()) {
            throw new IllegalArgumentException("Ticket 摘要格式无效");
        }
    }

    /** 有效期必须为正值；具体期限由签发服务决定。 */
    private void validateTtl(Duration ttl) {
        if (ttl == null || ttl.isZero() || ttl.isNegative()) {
            throw new IllegalArgumentException("Ticket 有效期必须大于 0");
        }
    }
}
