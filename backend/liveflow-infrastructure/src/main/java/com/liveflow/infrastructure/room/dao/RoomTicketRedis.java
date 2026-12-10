package com.liveflow.infrastructure.room.dao;

import java.time.Duration;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Repository;

/** 执行房间 Ticket 的 Redis 命令，不处理票据生成、绑定解析或会话校验。 */
@Repository
@Profile("redis")
public class RoomTicketRedis {
    private final StringRedisTemplate stringRedisTemplate;

    /** @param stringRedisTemplate 字符串 Redis 客户端 */
    public RoomTicketRedis(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }

    /**
     * 仅在 Key 不存在时原子写入值和过期时间。
     * @param key Ticket 摘要对应的 Key
     * @param value 序列化后的绑定信息
     * @param ttl Ticket 有效时长
     * @return true 为成功，false 为 Key 已存在，null 为无法确认
     */
    public Boolean setIfAbsent(String key, String value, Duration ttl) {
        return stringRedisTemplate.opsForValue().setIfAbsent(key, value, ttl);
    }

    /**
     * 原子读取并删除 Ticket；同一 Key 最多一个并发调用获得记录。
     * @param key Ticket 摘要对应的 Key
     * @return 存储值，不存在或已过期时为 null
     */
    public String getAndDelete(String key) {
        return stringRedisTemplate.opsForValue().getAndDelete(key);
    }
}
