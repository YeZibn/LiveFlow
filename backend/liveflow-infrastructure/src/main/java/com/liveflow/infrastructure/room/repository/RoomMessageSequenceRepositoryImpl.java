package com.liveflow.infrastructure.room.repository;

import com.liveflow.core.room.message.exception.RoomMessageSequenceStorageException;
import com.liveflow.core.room.message.persistence.RoomMessageSequenceRepository;
import com.liveflow.infrastructure.room.dao.RoomMessageSequenceRedis;
import java.util.Objects;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Repository;

/** 基于 Redis 的房间弹幕序号仓储，每个房间使用独立计数器。 */
@Repository
@Profile("redis")
public class RoomMessageSequenceRepositoryImpl implements RoomMessageSequenceRepository {
    private static final String KEY_PREFIX = "liveflow:room:message:sequence:";
    private final RoomMessageSequenceRedis roomMessageSequenceRedis;

    /** @param roomMessageSequenceRedis 房间序号 Redis 操作组件 */
    public RoomMessageSequenceRepositoryImpl(RoomMessageSequenceRedis roomMessageSequenceRedis) {
        this.roomMessageSequenceRedis = Objects.requireNonNull(roomMessageSequenceRedis, "房间序号 Redis 组件不能为空");
    }

    /** 原子申请序号；存储故障、结果未知和非正数都不能视为成功。 */
    @Override
    public long nextSequence(UUID roomId) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        Long sequence;
        try {
            sequence = roomMessageSequenceRedis.increment(KEY_PREFIX + roomId);
        } catch (DataAccessException failure) {
            // 命令可能已经执行但响应丢失；不能回退，因为并发请求可能已继续发号。
            throw new RoomMessageSequenceStorageException("房间弹幕序号存储不可用", failure);
        }
        if (sequence == null || sequence <= 0) {
            throw new RoomMessageSequenceStorageException("无法获取有效的房间弹幕序号");
        }
        return sequence;
    }
}
