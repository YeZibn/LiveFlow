package com.liveflow.core.room.message.service;

import com.liveflow.core.room.message.exception.RoomMessageFailure;
import com.liveflow.core.room.message.exception.RoomMessageRateLimitExceededException;
import com.liveflow.core.room.message.model.RoomMessage;
import com.liveflow.core.room.message.persistence.RoomMessageRateLimitRepository;
import com.liveflow.core.room.message.persistence.RoomMessageSequenceRepository;
import com.liveflow.core.room.message.policy.MessageContentPolicy;
import com.liveflow.core.room.message.producer.RoomMessageProducer;
import com.liveflow.core.room.service.RoomService;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

/** 编排弹幕校验、冷却、房间定序与发布。 */
@Service
@Profile("mysql & redis & kafka")
public class RoomMessageService {
    /** 暂沿用旧版账号发送冷却时间。 */
    private static final Duration SEND_COOLDOWN = Duration.ofSeconds(10);
    private final RoomService roomService;
    private final RoomMessageRateLimitRepository roomMessageRateLimitRepository;
    private final RoomMessageSequenceRepository roomMessageSequenceRepository;
    private final RoomMessageProducer roomMessageProducer;

    /**
     * @param roomService 查询目标房间是否存在
     * @param roomMessageRateLimitRepository 对发送者执行账号冷却检查
     * @param roomMessageSequenceRepository 在房间内分配递增序号
     * @param roomMessageProducer 将通过校验的弹幕交给消息队列，后续由两个消费组独立处理
     */
    public RoomMessageService(RoomService roomService, RoomMessageRateLimitRepository roomMessageRateLimitRepository,
            RoomMessageSequenceRepository roomMessageSequenceRepository, RoomMessageProducer roomMessageProducer) {
        this.roomService = Objects.requireNonNull(roomService, "房间服务不能为空");
        this.roomMessageRateLimitRepository = Objects.requireNonNull(roomMessageRateLimitRepository, "弹幕冷却仓储不能为空");
        this.roomMessageSequenceRepository = Objects.requireNonNull(roomMessageSequenceRepository, "房间序号仓储不能为空");
        this.roomMessageProducer = Objects.requireNonNull(roomMessageProducer, "弹幕发布器不能为空");
    }

    /**
     * 校验请求、分配序号并发布弹幕；仅在发布器确认后完成结果。
     * @param roomId 已解析的房间标识
     * @param senderId 来自可信登录会话的发送者 ID
     * @param rawContent 客户端输入的正文
     * @return 发布确认后包含弹幕对象的 Future；异常完成表示未发送或结果未知
     * @throws RoomMessageFailure 正文不合法或房间不存在
     * @throws RoomMessageRateLimitExceededException 账号仍在冷却中
     * @throws com.liveflow.core.room.message.exception.RoomMessageRateLimitStorageException 冷却存储不可用或结果未知
     * @throws com.liveflow.core.room.message.exception.RoomMessageSequenceStorageException 序号存储不可用或结果未知
     */
    public CompletableFuture<RoomMessage> submit(UUID roomId, long senderId, String rawContent) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        if (senderId <= 0) {
            throw new IllegalArgumentException("发送者 ID 必须大于 0");
        }
        // 先校验正文，再访问存储查询房间，避免非法输入产生数据库查询。
        String content = MessageContentPolicy.normalize(rawContent);
        if (roomService.findByRoomId(roomId) == null) {
            throw new RoomMessageFailure(RoomMessageFailure.Code.ROOM_NOT_FOUND);
        }
        // 合法请求才消耗冷却；多实例并发由仓储原子裁决。
        if (!roomMessageRateLimitRepository.tryAcquire(senderId, SEND_COOLDOWN)) {
            throw new RoomMessageRateLimitExceededException();
        }
        // 发号失败不回滚账号冷却；已分配的序号也不回收，允许出现缺口。
        long roomSeq = roomMessageSequenceRepository.nextSequence(roomId);
        // 标识和创建时间由服务端生成；创建对象不表示消息已经投递。
        UUID messageId = UUID.randomUUID();
        Instant createdAt = Instant.now();
        RoomMessage roomMessage = new RoomMessage(messageId, roomId, roomSeq, senderId, content, createdAt);
        // 只有发布 Future 正常完成才返回弹幕；不等待历史落库或实时广播。
        return roomMessageProducer.publish(roomMessage).thenApply(ignored -> roomMessage);
    }
}
