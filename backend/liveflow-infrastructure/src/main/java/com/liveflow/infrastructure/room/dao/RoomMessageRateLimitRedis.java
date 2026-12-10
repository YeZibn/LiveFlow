package com.liveflow.infrastructure.room.dao;

import java.time.Duration;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Repository;

/** 弹幕冷却 Redis 操作；业务 Key 的构造和结果解释由仓储负责。 */
@Repository
@Profile("redis")
public class RoomMessageRateLimitRedis {
    private final StringRedisTemplate stringRedisTemplate;

    /** @param stringRedisTemplate 字符串 Redis 客户端 */
    public RoomMessageRateLimitRedis(StringRedisTemplate stringRedisTemplate) { this.stringRedisTemplate = stringRedisTemplate; }

    /**
     * 仅当 Key 不存在时原子写入标记及过期时间；多实例并发时只有一个调用成功。
     * @param key 账号冷却 Key
     * @param cooldown 冷却时长
     * @return true 为写入成功，false 为 Key 已存在，null 为无法确认
     */
    public Boolean setIfAbsent(String key, Duration cooldown) {
        // 值仅作冷却标记，不保存消息 ID。
        return stringRedisTemplate.opsForValue().setIfAbsent(key, "1", cooldown);
    }
}
