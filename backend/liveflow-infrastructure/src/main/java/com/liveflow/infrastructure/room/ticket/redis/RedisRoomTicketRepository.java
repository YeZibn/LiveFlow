package com.liveflow.infrastructure.room.ticket.redis;

import com.liveflow.core.room.ticket.exception.RoomTicketStorageException;
import com.liveflow.core.room.ticket.model.RoomTicket;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import com.liveflow.core.room.ticket.persistence.RoomTicketRepository;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Repository;

/**
 * 基于 Redis 的房间 Ticket 仓储。
 *
 * <p>本类负责：
 * <ul>
 *     <li>根据 Ticket 摘要构造 Redis Key；</li>
 *     <li>转换 Ticket 绑定信息和 Redis 字符串；</li>
 *     <li>将 Redis 命令结果转换为仓储接口的返回值或异常。</li>
 * </ul>
 *
 * <p>保存使用带过期时间的 SET NX，兑换使用 GETDEL，避免并发重复兑换。
 */
@Repository
@Profile("redis")
public class RedisRoomTicketRepository implements RoomTicketRepository {
    /**
     * Ticket 记录的 Redis Key 前缀。
     *
     * <p>完整 Key 为：前缀 + Ticket 原文的 SHA-256 摘要。
     * Key 中不包含客户端持有的 Ticket 原文。
     */
    private static final String KEY_PREFIX = "liveflow:room:ticket:";
    /** 执行 Ticket Redis 命令的组件。 */
    private final StringRedisTemplate stringRedisTemplate;

    /**
     * 创建 Ticket 仓储。
     *
     * @param stringRedisTemplate Ticket Redis 操作组件
     */
    public RedisRoomTicketRepository(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = Objects.requireNonNull(
                stringRedisTemplate,
                "Ticket Redis 组件不能为空"
        );
    }

    /**
     * 保存 Ticket 的绑定信息，并同时设置有效期。
     *
     * <p>Redis 只在 Key 不存在时写入，避免覆盖已有 Ticket。
     *
     * @param ticket 待保存的 Ticket
     * @param binding Ticket 对应的用户、会话和房间
     * @param lifetime 有效期，必须大于 0
     * @return 保存成功返回 {@code true}；
     *         Ticket 已存在、未写入时返回 {@code false}
     * @throws IllegalArgumentException 有效期为空、为 0 或为负数
     * @throws RoomTicketStorageException Redis 故障或无法确认写入结果
     */
    @Override
    public boolean save(
            RoomTicket ticket,
            RoomTicketBinding binding,
            Duration lifetime
    ) {
        Objects.requireNonNull(ticket, "Ticket 不能为空");
        Objects.requireNonNull(binding, "Ticket 绑定不能为空");
        if (lifetime == null || lifetime.isZero() || lifetime.isNegative()) {
            throw new IllegalArgumentException("Ticket 有效期必须大于 0");
        }

        Boolean saved;
        try {
            saved = stringRedisTemplate.opsForValue().setIfAbsent(
                    keyOf(ticket),
                    encode(binding),
                    lifetime
            );
        } catch (DataAccessException failure) {
            /*
             * Redis 可能已经执行写入，但响应在网络中丢失。
             * 此时不能向调用方报告签发成功。
             */
            throw new RoomTicketStorageException(
                    "Ticket 存储不可用",
                    failure
            );
        }
        /*
         * null 表示当前调用没有取得可确认的布尔结果，
         * 不能把它当作写入成功或确定的 Key 冲突。
         */
        if (saved == null) {
            throw new RoomTicketStorageException("无法确认 Ticket 保存结果");
        }
        return saved;
    }

    /**
     * 原子读取并删除 Ticket 对应的绑定信息。
     *
     * <p>Ticket 不存在、已过期或已消费时返回 null。
     * 一旦 Redis 成功执行删除，即使记录解析失败，
     * 或后续业务校验失败，该 Ticket 也不能再次使用。
     *
     * @param ticket 待消费的 Ticket
     * @return Ticket 对应的绑定信息；不存在时返回 null
     * @throws RoomTicketStorageException Redis 故障或绑定记录损坏
     */
    @Override
    public RoomTicketBinding consume(RoomTicket ticket) {
        Objects.requireNonNull(ticket, "Ticket 不能为空");
        String value;
        try {
            value = stringRedisTemplate.opsForValue().getAndDelete(keyOf(ticket));
        } catch (DataAccessException failure) {
            /*
             * GETDEL 可能已经执行，但响应在网络中丢失。
             * 因此不能假定这张 Ticket 仍然可以使用。
             */
            throw new RoomTicketStorageException(
                    "Ticket 存储不可用",
                    failure
            );
        }
        if (value == null) {
            return null;
        }

        return decode(value);
    }

    /**
     * 使用 Ticket 摘要构造 Redis Key。
     *
     * @param ticket 房间 Ticket
     * @return 不包含 Ticket 原文的 Redis Key
     */
    private String keyOf(RoomTicket ticket) {
        return KEY_PREFIX + ticket.digest();
    }

    /**
     * 将绑定信息转换为 Redis 字符串。
     *
     * <p>格式为 {@code userId|sessionId|roomId}。
     * UUID 的标准字符串格式不包含分隔符 {@code |}。
     *
     * @param binding Ticket 绑定信息
     * @return 可保存在 Redis 中的字符串
     */
    private String encode(RoomTicketBinding binding) {
        return binding.userId()
                + "|" + binding.sessionId()
                + "|" + binding.roomId();
    }

    /**
     * 将 Redis 字符串还原为 Ticket 绑定信息。
     *
     * <p>记录字段缺失、用户 ID 非法或 UUID 格式错误时，
     * 按存储记录损坏处理，不视为 Ticket 不存在。
     *
     * @param value Redis 中保存的绑定字符串
     * @return 还原后的绑定信息
     * @throws RoomTicketStorageException 记录格式无效
     */
    private RoomTicketBinding decode(String value) {
        /*
         * 保留末尾空字段，避免不完整记录被误判为字段完整。
         */
        String[] parts = value.split("\\|", -1);
        if (parts.length != 3) {
            throw new RoomTicketStorageException("Ticket 绑定记录格式无效");
        }
        try {
            long userId = Long.parseLong(parts[0]);
            UUID sessionId = parseUuid(parts[1]);
            UUID roomId = parseUuid(parts[2]);

            return new RoomTicketBinding(
                    userId,
                    sessionId,
                    roomId
            );
        } catch (IllegalArgumentException failure) {
            throw new RoomTicketStorageException("Ticket 绑定记录格式无效", failure);
        }
    }

    /**
     * 解析标准小写 UUID。
     *
     * <p>写入 Redis 时使用 UUID 的标准字符串形式；
     * 读取时也要求格式一致，避免接受不规范的记录。
     *
     * @param value Redis 中的 UUID 字符串
     * @return 解析后的 UUID
     * @throws IllegalArgumentException UUID 格式无效或不规范
     */
    private UUID parseUuid(String value) {
        UUID uuid = UUID.fromString(value);

        if (!uuid.toString().equals(value)) {
            throw new IllegalArgumentException("UUID 格式无效");
        }
        return uuid;
    }
}
