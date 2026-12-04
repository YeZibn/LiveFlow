package com.liveflow.infrastructure.message;

import com.liveflow.core.room.message.RoomEvents;
import com.liveflow.core.room.message.RoomEvents.Queued;
import com.liveflow.core.room.message.RoomEvents.Receipt;
import com.liveflow.core.room.message.RoomEvents.Scope;
import com.liveflow.core.room.message.RoomMessageFailure;
import com.liveflow.core.room.message.RoomMessagePorts.Admission;
import com.liveflow.core.room.message.RoomMessagePorts.Receipts;
import com.liveflow.core.room.message.RoomMessagePorts.Reservation;
import com.liveflow.core.room.message.RoomMessagePorts.Sequencer;
import com.liveflow.infrastructure.resilience.RateLimitMetrics;
import com.liveflow.infrastructure.resilience.RateLimitSettings;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.LongSupplier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Repository;

import static com.liveflow.core.resilience.RoomMessageCircuitBreaker.Dependency.REDIS;
import static com.liveflow.core.room.message.RoomMessageFailure.Code.*;
import static com.liveflow.infrastructure.resilience.RateLimitMetrics.Outcome.*;
import static com.liveflow.infrastructure.resilience.RateLimitMetrics.Policy.ROOM_MESSAGES;

/** Redis 预约、回执索引与房间序号自愈存储。 */
@Repository
public class RedisMessageState implements Admission, Sequencer, Receipts {
    private static final DefaultRedisScript<List> CLAIM = script("claim-message", List.class);
    private static final DefaultRedisScript<Long> CONFIRM = script("confirm-message", Long.class);
    private static final DefaultRedisScript<Long> ROLLBACK = script("rollback-claim", Long.class);
    private static final DefaultRedisScript<Long> NEXT_SEQ = script("next-room-seq", Long.class);
    private static final DefaultRedisScript<Long> INIT_AND_NEXT_SEQ = script("init-and-next-room-seq", Long.class);

    private final StringRedisTemplate redis;
    private final String prefix;
    private final String cooldownMillis;
    private final long sequenceRecoveryGap;
    private final RateLimitMetrics metrics;
    private final Counter writebackFailures;

    /**
     * @param redis 业务 Redis 普通命令连接（需开启 AOF 持久化以保护房间序号键）
     * @param settings 限流配置，提供同账号两次新弹幕预约的冷却间隔
     * @param metrics 限流裁决延迟与结果指标
     * @param registry 预约状态写回失败计数器注册表
     * @param environment 部署环境前缀，用于在共享 Redis 中隔离多套环境
     * @param sequenceRecoveryGap 房间序号键丢失时基于 MySQL 水位叠加的安全步长（默认 1000）
     */
    public RedisMessageState(StringRedisTemplate redis, RateLimitSettings settings, RateLimitMetrics metrics,
            MeterRegistry registry,
            @Value("${liveflow.room-messages.v2.environment:local}") String environment,
            @Value("${liveflow.room-messages.v2.sequence-recovery-gap:1000}") long sequenceRecoveryGap) {
        if (!environment.matches("[A-Za-z0-9_-]{1,32}")) {
            throw new IllegalArgumentException("弹幕 Redis 命名无效");
        }
        if (sequenceRecoveryGap < 1) {
            throw new IllegalArgumentException("房间序号自愈步长必须为正数");
        }
        this.redis = redis;
        this.prefix = environment + ":liveflow:rooms:";
        this.cooldownMillis = Integer.toString(settings.roomCooldownMillis());
        this.sequenceRecoveryGap = sequenceRecoveryGap;
        this.metrics = metrics;
        this.writebackFailures = registry.counter("liveflow.room.messages.reservation.writeback.failures");
    }

    @Override
    public Optional<Queued> findQueued(Scope scope, String clientMessageId, String hash) {
        List<Object> entries;
        try {
            entries = redis.opsForHash().multiGet(submitKey(scope, clientMessageId),
                    List.of("submissionId", "contentHash", "phase", "admittedAtMs", "messageId", "roomSeq", "sentAt"));
        } catch (DataAccessException failure) {
            throw unavailable(failure);
        }
        if (entries.getFirst() == null) {
            return Optional.empty();
        }
        if (entries.get(1) == null || entries.get(4) == null) throw unavailable(null);
        if (!hash.equals(entries.get(1))) {
            throw new RoomMessageFailure(MESSAGE_ID_CONFLICT);
        }
        Queued base = queued(entries.getFirst(), entries.get(3), entries.get(4));
        if ("ACCEPTED".equals(entries.get(2))) {
            if (entries.get(5) == null || entries.get(6) == null) throw unavailable(null);
            return Optional.of(base.withAccepted(entries.get(5).toString(), entries.get(6).toString()));
        }
        if ("PENDING".equals(entries.get(2))) {
            throw new RoomMessageFailure(MESSAGE_SUBMISSION_UNKNOWN).withReceipt(base);
        }
        throw unavailable(null);
    }

    @Override
    public Reservation claim(Scope scope, String clientMessageId, String hash, String name) {
        UUID submissionId = UUID.randomUUID();
        UUID lease = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        long started = System.nanoTime();
        List<?> result;
        try {
            result = redis.execute(CLAIM,
                    List.of(account(scope) + ":cooldown", submitKey(scope, clientMessageId), receiptKey(scope, submissionId)),
                    submissionId.toString(), lease.toString(), messageId.toString(), hash, name, cooldownMillis,
                    Long.toString(RoomEvents.RECEIPT_SECONDS * 1000L));
        } catch (DataAccessException failure) {
            metrics.record(ROOM_MESSAGES, UNAVAILABLE, started);
            throw unavailable(failure);
        }

        String decision = result == null || result.isEmpty() ? "UNAVAILABLE" : result.getFirst().toString();
        return switch (decision) {
            case "NEW" -> {
                metrics.record(ROOM_MESSAGES, ALLOWED, started);
                yield new Reservation(queued(result.get(1), result.get(2), result.get(3)), lease, result.get(4).toString());
            }
            case "ACCEPTED" -> {
                Queued accepted = queued(result.get(1), result.get(2), result.get(3))
                        .withAccepted(result.get(4).toString(), result.get(5).toString());
                yield new Reservation(accepted, null, null);
            }
            case "CONFLICT" -> throw new RoomMessageFailure(MESSAGE_ID_CONFLICT);
            case "RATE" -> {
                metrics.record(ROOM_MESSAGES, LIMITED, started);
                throw new RoomMessageFailure(MESSAGE_RATE_LIMITED, retryAfter(result.get(1)));
            }
            case "PENDING" -> throw new RoomMessageFailure(MESSAGE_SUBMISSION_UNKNOWN)
                    .withReceipt(queued(result.get(1), result.get(2), result.get(3)));
            default -> {
                metrics.record(ROOM_MESSAGES, UNAVAILABLE, started);
                throw unavailable(null);
            }
        };
    }

    @Override
    public void markAccepted(Scope scope, String clientMessageId, Reservation reservation, String roomSeq, String sentAt) {
        try {
            Long outcome = redis.execute(CONFIRM,
                    List.of(submitKey(scope, clientMessageId), receiptKey(scope, reservation.queued().submissionId())),
                    reservation.queued().submissionId().toString(), reservation.leaseId().toString(), roomSeq, sentAt);
            if (outcome == null) writebackFailures.increment();
        } catch (RuntimeException failure) {
            writebackFailures.increment();
            throw failure;
        }
    }

    @Override
    public void rollback(Scope scope, String clientMessageId, Reservation reservation) {
        if (reservation.leaseId() == null) return;
        redis.execute(ROLLBACK,
                List.of(account(scope) + ":cooldown", submitKey(scope, clientMessageId),
                        receiptKey(scope, reservation.queued().submissionId())),
                reservation.queued().submissionId().toString(), reservation.leaseId().toString());
    }

    /**
     * 为房间分配下一个严格递增的正整数序号，分两阶段兼顾性能与 Redis 丢键自愈：
     * 1. 热路径（next-room-seq.lua）：序号键存在时直接 INCR 返回，仅需 1 次 Redis RTT。
     * 2. 自愈路径（返回 -1 即 MISS）：回调加载 MySQL 历史最大落库序号。
     *    新房（水位为 0）以 0 为基准；已有历史则叠加 sequenceRecoveryGap（默认 1000），
     *    跳过可能仍在 Kafka 队列中尚未落库的在途消息，再通过 SET NX + INCR 无锁初始化，
     *    保证多实例并发自愈时不会覆盖已被其他实例递增的值。
     */
    @Override
    public long nextSequence(String roomId, LongSupplier latestStoredSeqLoader) {
        String key = sequenceKey(roomId);
        Long next;
        try {
            next = redis.execute(NEXT_SEQ, List.of(key));
        } catch (DataAccessException failure) {
            throw unavailable(failure);
        }
        if (next != null && next > 0) {
            if (next > RoomEvents.MAX_SEQUENCE) throw unavailable(null);
            return next;
        }
        if (next == null || next != -1L) {
            throw unavailable(null);
        }

        // 序号键缺失时从 MySQL 最大落库序号无锁自愈，叠加安全步长避开在途未落库消息。
        long latestStored = latestStoredSeqLoader.getAsLong();
        long base = latestStored == 0L ? 0L : Math.addExact(latestStored, sequenceRecoveryGap);
        Long initialized;
        try {
            initialized = redis.execute(INIT_AND_NEXT_SEQ, List.of(key), Long.toString(base));
        } catch (DataAccessException failure) {
            throw unavailable(failure);
        }
        if (initialized == null || initialized < 1 || initialized > RoomEvents.MAX_SEQUENCE) {
            throw unavailable(null);
        }
        return initialized;
    }

    @Override
    public Optional<Receipt> find(Scope scope, UUID submissionId) {
        List<Object> entries = redis.opsForHash().multiGet(receiptKey(scope, submissionId),
                List.of("submissionId", "messageId", "status", "roomSeq", "sentAt", "expiresAtMs"));
        if (entries.getFirst() == null || entries.get(2) == null || entries.get(5) == null) {
            return Optional.empty();
        }
        try {
            UUID id = UUID.fromString(entries.getFirst().toString());
            UUID messageId = entries.get(1) == null ? null : UUID.fromString(entries.get(1).toString());
            String status = entries.get(2).toString();
            String roomSeq = entries.get(3) == null ? null : entries.get(3).toString();
            String sentAt = entries.get(4) == null ? null : entries.get(4).toString();
            String expiresAt = RoomEvents.UTC_MILLIS.format(Instant.ofEpochMilli(Long.parseLong(entries.get(5).toString())));
            return Optional.of(new Receipt(1, id, scope.roomId(), Long.toString(scope.userId()), scope.sessionId(),
                    status, messageId, roomSeq, sentAt, null, expiresAt));
        } catch (IllegalArgumentException failure) {
            throw unavailable(failure);
        }
    }

    @Override
    public void cacheAccepted(Scope scope, Receipt receipt) {
        String key = receiptKey(scope, receipt.submissionId());
        if (Boolean.TRUE.equals(redis.hasKey(key))) {
            redis.opsForHash().putAll(key, Map.of(
                    "status", "accepted",
                    "roomSeq", receipt.roomSeq(),
                    "sentAt", receipt.sentAt()));
        }
    }

    /** @return 房间实时广播使用的 Redis Pub/Sub 频道 */
    public String channel(String roomId) {
        return prefix + roomId + ":messages:v1";
    }

    /** @return 房间序号持久化键（供运维与集成测试核对） */
    public String sequenceKey(String roomId) {
        return prefix + "seq:{" + roomId + "}";
    }

    private String account(Scope scope) {
        return prefix + "message:{" + scope.userId() + "}";
    }

    private String submitKey(Scope scope, String clientMessageId) {
        return account(scope) + ":submit:" + scope.sessionId() + ":" + scope.roomId() + ":" + clientMessageId;
    }

    private String receiptKey(Scope scope, UUID submissionId) {
        return account(scope) + ":receipt:" + scope.sessionId() + ":" + scope.roomId() + ":" + submissionId;
    }

    private static Queued queued(Object submissionId, Object admittedAtMs, Object messageId) {
        try {
            return new Queued(UUID.fromString(submissionId.toString()),
                    Instant.ofEpochMilli(Long.parseLong(admittedAtMs.toString())),
                    UUID.fromString(messageId.toString()));
        } catch (RuntimeException failure) {
            throw unavailable(failure);
        }
    }

    private static long retryAfter(Object millis) {
        try {
            return Math.max(1L, Math.ceilDiv(Long.parseLong(millis.toString()), 1000L));
        } catch (RuntimeException failure) {
            throw unavailable(failure);
        }
    }

    private static RoomMessageFailure unavailable(Throwable cause) {
        return RoomMessageFailure.dependency(ROOM_MESSAGES_UNAVAILABLE, REDIS, cause);
    }

    private static <T> DefaultRedisScript<T> script(String name, Class<T> resultType) {
        var script = new DefaultRedisScript<T>();
        script.setLocation(new ClassPathResource("room/" + name + ".lua"));
        script.setResultType(resultType);
        return script;
    }
}
