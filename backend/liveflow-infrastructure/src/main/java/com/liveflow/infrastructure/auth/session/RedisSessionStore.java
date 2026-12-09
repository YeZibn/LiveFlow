package com.liveflow.infrastructure.auth.session;

import com.liveflow.core.auth.session.LoginSession;
import com.liveflow.core.auth.session.SessionStorageException;
import com.liveflow.core.auth.session.SessionStore;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Repository;

/**
 * Redis 认证会话仓储，每个账号使用一个 Hash 保存当前会话。
 *
 * 此类负责 Redis 数据与领域对象的转换。凭证摘要的比对和会话到期判断
 * 由调用仓储的会话服务负责。
 */
@Repository
@Profile("redis")
public class RedisSessionStore implements SessionStore {
    // 账号 ID 用于定位唯一的当前会话，键中不含浏览器持有的凭证。
    private static final String KEY_PREFIX = "liveflow:auth:session:v3:";
    private static final DefaultRedisScript<Long> REPLACE = script("auth/replace-session.lua");
    private static final DefaultRedisScript<Long> REVOKE = script("auth/revoke-session.lua");
    private final StringRedisTemplate redis;

    /** @param redis 使用字符串序列化的 Redis 客户端 */
    public RedisSessionStore(StringRedisTemplate redis) {
        this.redis = redis;
    }

    /**
     * 原子替换当前会话并设置绝对截止时间。
     * @param session 要保存的会话
     * @throws SessionStorageException 脚本拒绝写入、结果无法确认或 Redis 不可用
     */
    @Override
    public void replace(LoginSession session) {
        try {
            Long result = redis.execute(REPLACE, List.of(sessionKey(session.userId())),
                    session.sessionId().toString(), session.credentialHash(),
                    Long.toString(session.expiresAt().toEpochMilli()), session.csrfToken());
            // 结果为 0 包括待写会话已过期；空结果也无法证明写入成功。
            if (!Long.valueOf(1).equals(result)) {
                throw new SessionStorageException("无法确认会话写入结果");
            }
        } catch (DataAccessException failure) {
            throw new SessionStorageException("认证会话存储不可用", failure);
        }
    }

    /**
     * 读取当前会话，不刷新 Redis 的过期时间。
     * @param userId 正数账号 ID
     * @return 所有字段均不存在时返回空结果，否则返回还原的会话
     * @throws SessionStorageException Redis 不可用或会话字段不完整、格式无效
     */
    @Override
    public Optional<LoginSession> findCurrent(long userId) {
        try {
            List<Object> values = redis.opsForHash().multiGet(sessionKey(userId),
                    List.of("sessionId", "credentialHash", "expiresAtMs", "csrfToken"));
            // 全部字段缺失视为会话不存在；部分缺失意味着记录不完整。
            if (values.stream().allMatch(value -> value == null)) {
                return Optional.empty();
            }
            if (values.stream().anyMatch(value -> value == null)) {
                throw new SessionStorageException("认证会话数据不完整");
            }
            try {
                // 字段按 multiGet 请求的顺序返回，毫秒时间戳还原为绝对时间。
                return Optional.of(new LoginSession(userId, UUID.fromString((String) values.get(0)),
                        (String) values.get(1), (String) values.get(3),
                        Instant.ofEpochMilli(Long.parseLong((String) values.get(2)))));
            } catch (IllegalArgumentException | ClassCastException failure) {
                throw new SessionStorageException("认证会话数据格式无效", failure);
            }
        } catch (DataAccessException failure) {
            throw new SessionStorageException("认证会话存储不可用", failure);
        }
    }

    /**
     * 原子核对会话 ID 与摘要，仅在两者匹配时删除。
     * @param userId 会话所属账号 ID
     * @param sessionId 期望删除的会话 ID
     * @param credentialHash 期望删除的凭证摘要
     * @return 删除成功时为 true，会话不存在或任一字段不匹配时为 false
     * @throws SessionStorageException Redis 不可用或脚本结果无法确认
     */
    @Override
    public boolean revokeIfCurrent(long userId, UUID sessionId, String credentialHash) {
        try {
            Long result = redis.execute(REVOKE, List.of(sessionKey(userId)),
                    sessionId.toString(), credentialHash);
            if (result == null || (result != 0 && result != 1)) {
                throw new SessionStorageException("无法确认会话删除结果");
            }
            return result == 1;
        } catch (DataAccessException failure) {
            throw new SessionStorageException("认证会话存储不可用", failure);
        }
    }

    /**
     * 根据账号 ID 构造当前会话键。
     * @param userId 正数账号 ID
     * @return 当前会话的 Redis Key
     */
    private static String sessionKey(long userId) {
        if (userId <= 0) {
            throw new IllegalArgumentException("账号 ID 必须大于 0");
        }
        return KEY_PREFIX + userId;
    }

    /**
     * 从 classpath 加载返回整数的 Lua 脚本。
     * @param path 脚本资源路径
     * @return 可由 Redis 客户端执行的脚本
     */
    private static DefaultRedisScript<Long> script(String path) {
        var script = new DefaultRedisScript<Long>();
        script.setLocation(new ClassPathResource(path));
        script.setResultType(Long.class);
        return script;
    }
}
