package com.liveflow.infrastructure.room.dao;

import java.time.Duration;
import java.util.Objects;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Repository;

/**
 * 房间 Ticket 的 Redis 命令组件。
 *
 * <p>本类只负责执行 Redis 命令；
 * Redis Key 构造、绑定信息转换和命令结果解释由仓储实现负责。
 */
@Repository
@Profile("redis")
public class RoomTicketRedis {
    /** 用于执行字符串类型 Redis 操作。 */
    private final StringRedisTemplate redis;

    /**
     * 创建 Ticket Redis 命令组件。
     *
     * @param redis 字符串 Redis 客户端
     */
    public RoomTicketRedis(StringRedisTemplate redis) {
        this.redis = Objects.requireNonNull(
                redis,
                "Redis 客户端不能为空"
        );
    }

    /**
     * 仅在 Key 不存在时写入值，并同时设置有效期。
     *
     * <p>对应 Redis 的条件写入操作。
     * 如果 Key 已存在，不会覆盖原来的值或有效期。
     *
     * @param key Ticket 摘要对应的 Redis Key
     * @param value 序列化后的 Ticket 绑定信息
     * @param lifetime Key 的有效期
     * @return 写入成功返回 {@code true}；
     *         Key 已存在返回 {@code false}；
     *         {@code null} 表示当前调用未取得可确认的结果
     */
    public Boolean setIfAbsent(
            String key,
            String value,
            Duration lifetime
    ) {
        return redis.opsForValue().setIfAbsent(
                key,
                value,
                lifetime
        );
    }

    /**
     * 原子读取并删除指定 Key。
     *
     * <p>对应 Redis 的 {@code GETDEL} 命令。
     * 多个调用方同时执行时，最多只有一个调用方能取得原值。
     *
     * @param key Ticket 摘要对应的 Redis Key
     * @return 保存的绑定字符串；Key 不存在或已过期时返回 {@code null}
     */
    public String getAndDelete(String key) {
        return redis.opsForValue().getAndDelete(key);
    }
}
