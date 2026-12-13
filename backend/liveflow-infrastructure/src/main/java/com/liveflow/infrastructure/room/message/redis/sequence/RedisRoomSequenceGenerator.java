package com.liveflow.infrastructure.room.message.redis.sequence;

import com.liveflow.core.room.message.exception.RoomMessageSequenceStorageException;
import com.liveflow.core.room.message.sequence.RoomSequenceGenerator;
import java.util.Objects;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Repository;

/** 基于 Redis 的房间弹幕序号生成器，每个房间使用独立计数器。 */
@Repository
@Profile("redis")
public class RedisRoomSequenceGenerator implements RoomSequenceGenerator {
    /** 隔离当前业务的 Redis 键空间。 */
    private static final String KEY_PREFIX = "liveflow:room:message:sequence:";
    /** 访问 Redis 的客户端。 */
    private final StringRedisTemplate stringRedisTemplate;

    /** @param stringRedisTemplate 房间序号 Redis 操作组件 */
    public RedisRoomSequenceGenerator(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = Objects.requireNonNull(stringRedisTemplate, "房间序号 Redis 组件不能为空");
    }

    /** 原子申请序号；存储故障、结果未知和非正数都不能视为成功。 */
    @Override
    public long nextSequence(UUID roomId) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        Long sequence;
        try {
            sequence = stringRedisTemplate.opsForValue().increment(KEY_PREFIX + roomId);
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
