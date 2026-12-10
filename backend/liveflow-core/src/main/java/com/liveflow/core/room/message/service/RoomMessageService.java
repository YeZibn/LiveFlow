package com.liveflow.core.room.message.service;

import com.liveflow.core.room.message.exception.RoomMessageFailure;
import com.liveflow.core.room.message.exception.RoomMessageRateLimitExceededException;
import com.liveflow.core.room.message.model.RoomMessage;
import com.liveflow.core.room.message.persistence.RoomMessageRateLimitRepository;
import com.liveflow.core.room.message.persistence.RoomMessageSequenceRepository;
import com.liveflow.core.room.message.policy.MessageContentPolicy;
import com.liveflow.core.room.service.RoomService;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

/** 校验房间与正文，并创建当前阶段的弹幕业务对象。 */
@Service
@Profile("mysql & redis")
public class RoomMessageService {
    /** 暂沿用旧版账号发送冷却时间。 */
    private static final Duration SEND_COOLDOWN = Duration.ofSeconds(10);
    private final RoomService rooms;
    private final RoomMessageRateLimitRepository rateLimits;
    private final RoomMessageSequenceRepository sequences;

    /** @param rooms 房间服务 @param rateLimits 账号冷却仓储 @param sequences 房间序号仓储 */
    public RoomMessageService(RoomService rooms, RoomMessageRateLimitRepository rateLimits,
            RoomMessageSequenceRepository sequences) {
        this.rooms = Objects.requireNonNull(rooms, "房间服务不能为空");
        this.rateLimits = Objects.requireNonNull(rateLimits, "弹幕冷却仓储不能为空");
        this.sequences = Objects.requireNonNull(sequences, "房间序号仓储不能为空");
    }

    /**
     * 校验请求、生成消息标识并分配房间序号；此方法尚不保存或投递弹幕。
     * @param roomId 已解析的房间标识
     * @param senderId 来自可信登录会话的发送者 ID
     * @param rawContent 客户端输入的正文
     * @return 通过校验的新弹幕对象
     * @throws RoomMessageFailure 正文不合法或房间不存在
     * @throws RoomMessageRateLimitExceededException 账号仍在冷却中
     * @throws com.liveflow.core.room.message.exception.RoomMessageRateLimitStorageException 冷却存储不可用或结果未知
     * @throws com.liveflow.core.room.message.exception.RoomMessageSequenceStorageException 序号存储不可用或结果未知
     */
    public RoomMessage submit(UUID roomId, long senderId, String rawContent) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        if (senderId <= 0) {
            throw new IllegalArgumentException("发送者 ID 必须大于 0");
        }
        // 先校验正文，再访问存储查询房间，避免非法输入产生数据库查询。
        String content = MessageContentPolicy.normalize(rawContent);
        if (rooms.findByRoomId(roomId) == null) {
            throw new RoomMessageFailure(RoomMessageFailure.Code.ROOM_NOT_FOUND);
        }
        // 合法请求才消耗冷却；多实例并发由仓储原子裁决。
        if (!rateLimits.tryAcquire(senderId, SEND_COOLDOWN)) {
            throw new RoomMessageRateLimitExceededException();
        }
        // 发号失败不回滚账号冷却；已分配的序号也不回收，允许出现缺口。
        long roomSeq = sequences.nextSequence(roomId);
        return new RoomMessage(UUID.randomUUID(), roomId, roomSeq, senderId, content);
    }
}
