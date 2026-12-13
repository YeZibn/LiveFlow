package com.liveflow.infrastructure.auth.session.dao;

import java.util.List;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Repository;

/** 执行会话 Redis 读写；替换和撤销分别使用单次 Lua 调用保持原子性。 */
@Repository
@Profile("redis")
public class SessionRedis {
    /** 原子替换同一账号的当前会话。 */
    private static final DefaultRedisScript<Long> REPLACE = script("auth/replace-session.lua");
    /** 仅在目标仍为当前会话时删除，保护并发新登录。 */
    private static final DefaultRedisScript<Long> REVOKE = script("auth/revoke-session.lua");
    /** 访问 Redis 的客户端。 */
    private final StringRedisTemplate stringRedisTemplate;

    /** @param stringRedisTemplate 字符串 Redis 客户端 */
    public SessionRedis(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }

    /** 原子替换当前会话并设置绝对截止时间。 */
    public Long replace(String key, String sessionId, String hash, String expiresAt, String csrfToken) {
        return stringRedisTemplate.execute(REPLACE, List.of(key), sessionId, hash, expiresAt, csrfToken);
    }

    /** 读取会话字段，不刷新过期时间；顺序由调用方指定。 */
    public List<Object> read(String key, List<Object> fields) {
        return stringRedisTemplate.opsForHash().multiGet(key, fields);
    }

    /** 原子比较会话 ID 和摘要，匹配时才删除。 */
    public Long revoke(String key, String sessionId, String hash) {
        return stringRedisTemplate.execute(REVOKE, List.of(key), sessionId, hash);
    }

    /** 加载 classpath 中返回整数的 Lua 脚本。 */
    private static DefaultRedisScript<Long> script(String path) {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource(path));
        script.setResultType(Long.class);
        return script;
    }
}
