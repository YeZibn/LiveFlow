package com.liveflow.infrastructure.auth;

import com.liveflow.core.auth.AuthFailure;
import com.liveflow.core.auth.session.AuthSessionStore;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Repository;

import static com.liveflow.core.auth.AuthFailure.Code.*;

/** 在 Redis 中读写每个账号唯一的当前会话。 */
@Repository
public class AuthSessionRepository implements AuthSessionStore {

    private static final DefaultRedisScript<Long> REPLACE = script("replace-session");
    private static final DefaultRedisScript<Long> REVOKE = script("revoke-session");
    private static final DefaultRedisScript<Long> CREATE_ANONYMOUS = script("create-anonymous-session");
    private static final DefaultRedisScript<Long> CONSUME_ANONYMOUS = script("consume-anonymous-session");
    private final StringRedisTemplate redis;

    /** @param redis 认证会话的 Redis 客户端 */
    public AuthSessionRepository(StringRedisTemplate redis) {
        this.redis = redis;
    }

    /**
     * {@inheritDoc}
     * 只读取 sessionId 字段。键缺失表示会话过期或已撤销，ID 不同表示已被替换。
     */
    @Override
    public void requireCurrent(long userId, UUID sessionId) {
        Object current;
        try {
            current = redis.opsForHash().get(key(userId), "sessionId");
        } catch (DataAccessException ex) {
            throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
        }
        if (current == null) {
            throw new AuthFailure(AUTH_SESSION_INACTIVE);
        }
        if (!sessionId.toString().equals(current)) {
            throw new AuthFailure(AUTH_SESSION_REPLACED);
        }
    }

    @Override
    public List<SessionState> checkCurrentBatch(List<SessionTarget> targets) {
        if (targets.isEmpty()) return List.of();
        List<Long> uniqueUsers = new ArrayList<>(new LinkedHashSet<>(targets.stream().map(SessionTarget::userId).toList()));
        byte[] field = "sessionId".getBytes(StandardCharsets.UTF_8);
        List<Object> raw;
        try {
            raw = redis.executePipelined((RedisCallback<Object>) connection -> {
                for (Long uid : uniqueUsers) {
                    connection.hashCommands().hGet(key(uid).getBytes(StandardCharsets.UTF_8), field);
                }
                return null;
            });
        } catch (DataAccessException ex) {
            throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
        }
        if (raw.size() != uniqueUsers.size()) {
            throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
        }
        Map<Long, String> currentByUser = new HashMap<>(uniqueUsers.size() * 2);
        for (int i = 0; i < uniqueUsers.size(); i++) {
            Object val = raw.get(i);
            if (val != null) {
                currentByUser.put(uniqueUsers.get(i), val.toString());
            }
        }
        List<SessionState> states = new ArrayList<>(targets.size());
        for (var target : targets) {
            String current = currentByUser.get(target.userId());
            if (current == null) {
                states.add(SessionState.INACTIVE);
            } else if (!target.sessionId().toString().equals(current)) {
                states.add(SessionState.REPLACED);
            } else {
                states.add(SessionState.ACTIVE);
            }
        }
        return states;
    }

    @Override
    public Session authenticate(long userId, String digest) {
        List<Object> fields;
        try {
            fields = redis.opsForHash().multiGet(key(userId), List.of("sessionId", "expiresAtMs", "credentialHash", "csrfToken"));
        } catch (DataAccessException failure) {
            throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
        }
        if (fields.get(0) == null) {
            throw new AuthFailure(AUTH_SESSION_INACTIVE);
        }
        if (!(fields.get(0) instanceof String sessionId) || !(fields.get(1) instanceof String expiry)
                || !(fields.get(2) instanceof String currentDigest) || !(fields.get(3) instanceof String csrfToken)) {
            throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
        }
        Session session;
        try {
            session = new Session(userId, UUID.fromString(sessionId), Instant.ofEpochMilli(Long.parseLong(expiry)), csrfToken);
        } catch (IllegalArgumentException failure) {
            throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
        }
        if (!session.expiresAt().isAfter(Instant.now())
                || !MessageDigest.isEqual(digest.getBytes(StandardCharsets.US_ASCII),
                        currentDigest.getBytes(StandardCharsets.US_ASCII))) {
            throw new AuthFailure(AUTH_SESSION_INACTIVE);
        }
        return session;
    }

    @Override
    public void replace(Session session, String digest) {
        if (execute(REPLACE, List.of(key(session.userId())), session.sessionId().toString(), digest,
                Long.toString(session.expiresAt().toEpochMilli()), session.csrfToken()) != 1) {
            throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
        }
    }

    @Override
    public void revoke(long userId, UUID sessionId, String digest) {
        if (execute(REVOKE, List.of(key(userId)), sessionId.toString(), digest) != 1) {
            throw new AuthFailure(AUTH_SESSION_INACTIVE);
        }
    }

    @Override
    public AnonymousSession findAnonymous(String digest) {
        String stored;
        try {
            stored = redis.opsForValue().get(anonymousKey(digest));
        } catch (DataAccessException failure) {
            throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
        }
        if (stored == null) return null;
        int separator = stored.indexOf(':');
        if (separator <= 0 || stored.length() - separator != 44) {
            throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
        }
        try {
            var expiresAt = Instant.ofEpochMilli(Long.parseLong(stored.substring(0, separator)));
            return expiresAt.isAfter(Instant.now())
                    ? new AnonymousSession(digest, stored.substring(separator + 1), expiresAt) : null;
        } catch (NumberFormatException failure) {
            throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
        }
    }

    @Override
    public void createAnonymous(AnonymousSession session) {
        if (execute(CREATE_ANONYMOUS, List.of(anonymousKey(session.digest())), anonymousValue(session),
                Long.toString(session.expiresAt().toEpochMilli())) != 1) {
            throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
        }
    }

    @Override
    public void consumeAnonymous(AnonymousSession session) {
        if (execute(CONSUME_ANONYMOUS, List.of(anonymousKey(session.digest())), anonymousValue(session)) != 1) {
            throw new AuthFailure(AUTH_CSRF_INVALID);
        }
    }

    private static String anonymousValue(AnonymousSession session) {
        return session.expiresAt().toEpochMilli() + ":" + session.csrfToken();
    }

    private static String anonymousKey(String digest) {
        return "liveflow:auth:csrf-pre:" + digest;
    }

    /**
     * 执行一次 Redis 脚本，并统一处理无法确认的执行结果。
     * @param script 对应会话变更 Lua 脚本
     * @param keys 脚本按顺序读取的 KEYS
     * @param args 脚本按顺序读取的 ARGV，时间单位由各脚本定义
     * @return 脚本返回的整数状态或时间值
     * @throws AuthFailure 存储不可用或脚本未返回可确认的结果
     */
    private long execute(DefaultRedisScript<Long> script, List<String> keys, String... args) {
        try {
            Long result = redis.execute(script, keys, (Object[]) args);
            if (result != null) {
                return result;
            }
        } catch (DataAccessException ex) {
            throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
        }
        throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
    }

    /**
     * 生成账号当前会话的 Redis 键。
     * @param userId 账号 ID，用作 Redis Cluster 哈希标签
     * @return 对应唯一会话记录的键
     */
    private static String key(long userId) {
        return "liveflow:auth:session:v3:{" + userId + "}";
    }

    /**
     * 从类路径读取认证脚本并声明其整数返回类型。
     * @param name auth 目录中不带扩展名的 Lua 文件名
     * @return 可交给 StringRedisTemplate 执行的脚本
     */
    private static DefaultRedisScript<Long> script(String name) {
        var script = new DefaultRedisScript<Long>();
        script.setLocation(new ClassPathResource("auth/" + name + ".lua"));
        script.setResultType(Long.class);
        return script;
    }
}
