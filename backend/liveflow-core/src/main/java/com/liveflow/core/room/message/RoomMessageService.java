package com.liveflow.core.room.message;

import com.liveflow.core.profile.service.UserProfileService;
import com.liveflow.core.resilience.RoomMessageCircuitBreaker;
import com.liveflow.core.resilience.RoomMessageCircuitBreaker.Permit;
import com.liveflow.core.room.RoomUuid;
import com.liveflow.core.room.message.RoomEvents.Accepted;
import com.liveflow.core.room.message.RoomEvents.Queued;
import com.liveflow.core.room.message.RoomEvents.Receipt;
import com.liveflow.core.room.message.RoomEvents.Scope;
import com.liveflow.core.room.message.RoomMessagePorts.PublishSlot;
import com.liveflow.core.room.message.RoomMessagePorts.Reservation;
import com.liveflow.core.room.service.RoomExistenceStore;
import com.liveflow.core.room.service.RoomService;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.regex.Pattern;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionException;

import static com.liveflow.core.resilience.RoomMessageCircuitBreaker.Dependency.MYSQL;
import static com.liveflow.core.room.message.RoomMessageFailure.Code.*;

/** 编排弹幕预约、Redis 房间定序、同步失败回滚、Kafka 幂等直写及回执兜底查询。 */
@Service
public class RoomMessageService {
    private static final Pattern EDGE_WHITESPACE = Pattern.compile("(?U)\\A\\s+|\\s+\\z");
    private final RoomService rooms;
    private final UserProfileService profiles;
    private final RoomMessagePorts.Admission admission;
    private final RoomMessagePorts.Sequencer sequencer;
    private final RoomMessagePorts.Producer producer;
    private final RoomMessagePorts.Receipts receipts;
    private final RoomHistoryService history;
    private final RoomMessageCircuitBreaker circuit;

    /**
     * 构造弹幕发送与回执查询编排服务。
     * @param rooms 房间存在性查询（接入房间存在性缓存与回源保护）
     * @param profiles 认证账号资料读取，用于捕获发送时的显示名快照
     * @param admission Redis 同槽预约、10 秒账号冷却、确认与回滚端口
     * @param sequencer Redis 房间原子定序及丢键自愈端口
     * @param producer Kafka accepted 主题幂等生产者
     * @param receipts Redis 同槽回执索引读写端口
     * @param history MySQL 历史读写服务，用于序号自愈水位读取与 PENDING 回执反查兜底
     * @param circuit 单实例弹幕发送熔断器
     */
    public RoomMessageService(RoomService rooms, UserProfileService profiles, RoomMessagePorts.Admission admission,
            RoomMessagePorts.Sequencer sequencer, RoomMessagePorts.Producer producer,
            RoomMessagePorts.Receipts receipts, RoomHistoryService history, RoomMessageCircuitBreaker circuit) {
        this.rooms = rooms;
        this.profiles = profiles;
        this.admission = admission;
        this.sequencer = sequencer;
        this.producer = producer;
        this.receipts = receipts;
        this.history = history;
        this.circuit = circuit;
    }

    /**
     * 校验输入并在发送链路获得许可后完成预约、定序与 Kafka 幂等直写。
     * @param scope 来自安全过滤链和路径的提交作用域
     * @param clientMessageId 客户端为本次正文生成的 UUID
     * @param rawContent 原始弹幕正文
     * @return HTTP 可使用的回执信息，以及独立完成的 Broker 确认
     * @throws RoomMessageFailure 提交无效、超额、冲突、不可用或确认未知
     */
    public SendAttempt send(Scope scope, String clientMessageId, String rawContent) {
        if (!RoomUuid.isCanonical(scope.roomId()) || !RoomUuid.isCanonical(clientMessageId)) {
            throw new RoomMessageFailure(INVALID_REQUEST);
        }
        String content = normalize(rawContent);
        // 准入拒绝发生在读取发送绑定、房间和资料之前，不会消耗账号冷却。
        var permit = circuit.tryAcquire().orElseThrow(() -> new RoomMessageFailure(ROOM_MESSAGES_UNAVAILABLE));
        try {
            return submit(scope, clientMessageId, content, permit);
        } catch (RuntimeException failure) {
            settleFailure(permit, failure);
            throw failure;
        }
    }

    /**
     * 查询本人当前会话的提交回执；Redis 处于 pending 时按 messageId 反查 MySQL 唯一索引兜底。
     * @param scope 已认证的作用域
     * @param submissionId 预约公开 UUID
     * @return 已确认的终态回执，未确认或无权查看时为空
     */
    public Optional<Receipt> findReceipt(Scope scope, UUID submissionId) {
        Optional<Receipt> found;
        try {
            found = receipts.find(scope, submissionId);
        } catch (DataAccessException failure) {
            throw new RoomMessageFailure(ROOM_MESSAGES_UNAVAILABLE);
        }
        if (found.isEmpty()) {
            return Optional.empty();
        }
        Receipt current = found.get();
        if ("accepted".equals(current.status())) {
            return Optional.of(current);
        }
        // 仅在 Broker 确认后未成功写回 Redis（或发送超时）时回执才会停留在 pending；
        // 此时利用预约阶段预生成的全局唯一 messageId 反查 MySQL，避免维护独立的回执消费组与重建任务。
        if ("pending".equals(current.status()) && current.messageId() != null) {
            Optional<RoomEvents.Message> persisted;
            try {
                persisted = history.findByMessageId(scope.roomId(), current.messageId());
            } catch (DataAccessException | TransactionException failure) {
                throw new RoomMessageFailure(ROOM_MESSAGES_UNAVAILABLE);
            }
            if (persisted.isPresent()) {
                var message = persisted.get();
                var resolved = new Receipt(1, current.submissionId(), current.roomId(), current.userId(),
                        current.sessionId(), "accepted", message.messageId(), message.roomSeq(), message.sentAt(),
                        null, current.expiresAt());
                try {
                    // 尽力回写 Redis，让同一 submissionId 的后续查询直接命中缓存而不再查库。
                    receipts.cacheAccepted(scope, resolved);
                } catch (RuntimeException ignored) {
                    // 回写 Redis 失败不影响本次已从 MySQL 确认的回执返回。
                }
                return Optional.of(resolved);
            }
        }
        return Optional.empty();
    }

    /**
     * 单次弹幕提交的核心编排：
     * 1. 先只读检查既有预约，命中已确认记录时直接幂等返回（跳过查房、定序与生产，且归还熔断许可）。
     * 2. 校验房间存在性与发送者显示名；若期间发生并发确认，允许读回既有结果。
     * 3. 在写入 Redis 冷却前先预占本机 Producer 并发名额，防止本机过载时误扣用户冷却。
     * 4. 依次完成 {userId} 槽预约与 {roomId} 槽定序；消息未交给 Kafka 前的同步失败均执行原子回滚。
     * 5. 交由幂等 Producer 直写 accepted 主题，仅在 Broker 确认后回报熔断成功并异步写回 ACCEPTED 状态。
     */
    private SendAttempt submit(Scope scope, String clientMessageId, String content, Permit permit) {
        String hash = RoomEvents.hash(content);
        var original = admission.findQueued(scope, clientMessageId, hash);
        if (original.isPresent()) {
            return existing(original.get(), permit);
        }
        String sender;
        try {
            if (!rooms.exists(scope.roomId())) {
                throw new RoomMessageFailure(ROOM_NOT_FOUND);
            }
            sender = profiles.read(scope.userId()).displayName();
        } catch (RoomExistenceStore.Unavailable | DataAccessException | TransactionException unavailable) {
            // 查房或资料查询期间，另一个相同请求可能已经取得 Broker 确认，优先读回既有结果。
            var concurrent = admission.findQueued(scope, clientMessageId, hash);
            if (concurrent.isPresent()) return existing(concurrent.get(), permit);
            // 房间缓存回源预算拒绝属于本机保护，归还熔断许可；真实 MySQL 异常才计入依赖失败率。
            if (unavailable instanceof RoomExistenceStore.Unavailable) {
                throw new RoomMessageFailure(ROOM_MESSAGES_UNAVAILABLE);
            }
            throw RoomMessageFailure.dependency(ROOM_MESSAGES_UNAVAILABLE, MYSQL, unavailable);
        }

        // 先预占 Producer 并发名额与停写检查，避免预约成功后才因本机名额满被拒。
        PublishSlot slot = producer.acquireSlot();
        Reservation reservation;
        try {
            reservation = admission.claim(scope, clientMessageId, hash, sender);
        } catch (RuntimeException failure) {
            slot.release();
            throw failure;
        }
        var queued = reservation.queued();
        if (reservation.leaseId() == null) {
            // leaseId 为空表示并发请求刚刚已完成预约确认，直接归还本次名额并幂等返回。
            slot.release();
            return existing(queued, permit);
        }

        long sequence;
        try {
            // 房间序号键位于 {roomId} 槽，与 {userId} 槽分步执行以兼容 Redis Cluster；
            // 仅在序号键丢失（MISS）时才会回调 latestStoredSeqLoader 读取 MySQL 水位自愈。
            sequence = sequencer.nextSequence(scope.roomId(), () -> {
                try {
                    return history.latestStoredSeq(scope.roomId());
                } catch (DataAccessException | TransactionException failure) {
                    throw RoomMessageFailure.dependency(ROOM_MESSAGES_UNAVAILABLE, MYSQL, failure);
                }
            });
        } catch (RuntimeException failure) {
            // 定序失败时消息尚未发往 Kafka，安全释放名额并回滚冷却、预约与回执占位。
            slot.release();
            safeRollback(scope, clientMessageId, reservation);
            throw failure;
        }

        String roomSeq = Long.toString(sequence);
        String sentAt = RoomEvents.UTC_MILLIS.format(queued.admittedAt());
        var accepted = queued.withAccepted(roomSeq, sentAt);
        var event = new Accepted(1, scope.roomId(), roomSeq, queued.messageId(), Long.toString(scope.userId()),
                reservation.senderName(), content, sentAt);
        try {
            var confirmation = producer.publish(event, slot).handle((ignored, failure) -> {
                if (failure != null) {
                    Throwable cause = failure instanceof CompletionException ? failure.getCause() : failure;
                    settleFailure(permit, cause);
                    if (cause instanceof RoomMessageFailure result) throw withKnownReceipt(result, queued);
                    throw new CompletionException(cause);
                }
                permit.succeeded();
                // Broker 确认后在虚拟线程异步写回 Redis ACCEPTED 状态，避免写回延迟阻塞 202 响应；
                // 即使写回失败，回执接口仍可通过 MySQL 唯一索引兜底查到已落库记录。
                Thread.startVirtualThread(() -> {
                    try {
                        admission.markAccepted(scope, clientMessageId, reservation, roomSeq, sentAt);
                    } catch (RuntimeException ignoredWriteback) {
                        // 写回指标由存储层记录，不确定态回执可反查 MySQL。
                    }
                });
                return accepted;
            });
            return new SendAttempt(accepted, confirmation);
        } catch (RoomMessageFailure failure) {
            // 仅当错误码不是 MESSAGE_SUBMISSION_UNKNOWN（即确认消息尚未发出）时才执行回滚；
            // 结果未知时必须保留 PENDING 预约，防止重复发号或绕过 10 秒冷却。
            if (failure.code() != MESSAGE_SUBMISSION_UNKNOWN) {
                safeRollback(scope, clientMessageId, reservation);
            }
            throw withKnownReceipt(failure, queued);
        } catch (RuntimeException failure) {
            safeRollback(scope, clientMessageId, reservation);
            throw failure;
        }
    }

    private void safeRollback(Scope scope, String clientMessageId, Reservation reservation) {
        try {
            admission.rollback(scope, clientMessageId, reservation);
        } catch (RuntimeException ignored) {
            // 回滚失败不掩盖原始错误，预约与冷却按原绝对截止到期。
        }
    }

    private static SendAttempt existing(Queued queued, Permit permit) {
        permit.release();
        return new SendAttempt(queued, CompletableFuture.completedFuture(queued));
    }

    private static void settleFailure(Permit permit, Throwable failure) {
        if (failure instanceof RoomMessageFailure roomFailure && roomFailure.dependency() != null) {
            permit.failed(roomFailure.dependency(), roomFailure);
        } else {
            permit.release();
        }
    }

    private static RoomMessageFailure withKnownReceipt(RoomMessageFailure failure, Queued reservation) {
        return failure.code() == MESSAGE_SUBMISSION_UNKNOWN ? failure.withReceipt(reservation) : failure;
    }

    /**
     * @param reservation 已知的预约与定序元数据，即使 HTTP 提前结束也可用于只读回执查询
     * @param confirmation Broker 确认的独立生命周期，HTTP 层应在其副本上施加等待上限
     */
    public record SendAttempt(Queued reservation, CompletableFuture<Queued> confirmation) {}

    /**
     * @param raw 输入原文
     * @return 保留内部空白的规范化单行正文
     * @throws RoomMessageFailure 原始字符或长度不合法
     */
    public static String normalize(String raw) {
        if (raw == null || raw.codePoints().anyMatch(point -> Character.isISOControl(point)
                || point == 0x2028 || point == 0x2029
                || (point >= Character.MIN_SURROGATE && point <= Character.MAX_SURROGATE))) {
            throw new RoomMessageFailure(INVALID_REQUEST);
        }
        String content = EDGE_WHITESPACE.matcher(raw).replaceAll("");
        int length = content.codePointCount(0, content.length());
        if (length < 1 || length > 100) {
            throw new RoomMessageFailure(INVALID_REQUEST);
        }
        return content;
    }
}
