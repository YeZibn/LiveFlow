package com.liveflow.infrastructure.room.dao;

import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Repository;

/** 房间序号 Redis 操作；Key 构造及结果解释由仓储负责。 */
@Repository
@Profile("redis")
public class RoomMessageSequenceRedis {
    private final StringRedisTemplate stringRedisTemplate;

    /** @param stringRedisTemplate 字符串 Redis 客户端 */
    public RoomMessageSequenceRedis(StringRedisTemplate stringRedisTemplate) { this.stringRedisTemplate = stringRedisTemplate; }

    /**
     * 原子递增整数；Key 不存在时从 0 递增，首次返回 1。
     * 此操作不设置 TTL，也不会清除已有 Key 的 TTL。
     * @param key 房间序号计数器 Key
     * @return 新序号；null 表示当前调用无法确认结果
     */
    public Long increment(String key) { return stringRedisTemplate.opsForValue().increment(key); }
}
