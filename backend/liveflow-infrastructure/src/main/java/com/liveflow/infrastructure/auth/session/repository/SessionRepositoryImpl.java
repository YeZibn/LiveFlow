package com.liveflow.infrastructure.auth.session.repository;

import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.exception.SessionStorageException;
import com.liveflow.core.auth.session.persistence.SessionRepository;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import com.liveflow.infrastructure.auth.session.dao.SessionRedis;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Repository;

/**
 * Redis 认证会话仓储，每个账号使用一个 Hash 保存当前会话。
 *
 * 此类负责 Redis 数据与领域对象的转换。凭证摘要的比对和会话到期判断
 * 由调用仓储的会话服务负责。
 */
@Repository
@Profile("redis")
public class SessionRepositoryImpl implements SessionRepository {
    // 账号 ID 用于定位唯一的当前会话，键中不含浏览器持有的凭证。
    /** 隔离当前业务的 Redis 键空间。 */
    private static final String KEY_PREFIX = "liveflow:auth:session:v3:";
    /** 执行会话替换和条件撤销。 */
    private final SessionRedis sessionRedis;

    /** @param sessionRedis 使用字符串序列化的 Redis 客户端 */
    public SessionRepositoryImpl(SessionRedis sessionRedis) {
        this.sessionRedis = sessionRedis;
    }

    /**
     * 原子替换当前会话并设置绝对截止时间。
     * @param session 要保存的会话
     * @throws SessionStorageException 脚本拒绝写入、结果无法确认或 Redis 不可用
     */
    @Override
    public void replace(LoginSession session) {
        try {
            String key = sessionKey(session.userId());
            String sessionId = session.sessionId().toString();
            String credentialHash = session.credentialHash();
            String expiresAtMillis = Long.toString(session.expiresAt().toEpochMilli());
            String csrfToken = session.csrfToken();
            Long result = sessionRedis.replace(key, sessionId, credentialHash, expiresAtMillis, csrfToken);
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
     * @return 所有字段均不存在时返回 null，否则返回还原的会话
     * @throws SessionStorageException Redis 不可用或会话字段不完整、格式无效
     */
    @Override
    public LoginSession findCurrent(long userId) {
        try {
            String key = sessionKey(userId);
            List<Object> fieldNames = List.of("sessionId", "credentialHash", "expiresAtMs", "csrfToken");
            List<Object> fieldValues = sessionRedis.read(key, fieldNames);
            // 全部字段缺失视为会话不存在；部分缺失意味着记录不完整。
            boolean allFieldsMissing = true;
            boolean hasMissingField = false;
            for (Object fieldValue : fieldValues) {
                if (fieldValue == null) {
                    hasMissingField = true;
                } else {
                    allFieldsMissing = false;
                }
            }
            if (allFieldsMissing) {
                return null;
            }
            if (hasMissingField) {
                throw new SessionStorageException("认证会话数据不完整");
            }
            try {
                // 字段按 multiGet 请求的顺序返回，毫秒时间戳还原为绝对时间。
                String sessionIdText = (String) fieldValues.get(0);
                UUID sessionId = UUID.fromString(sessionIdText);
                String credentialHash = (String) fieldValues.get(1);
                String csrfToken = (String) fieldValues.get(3);
                String expiresAtText = (String) fieldValues.get(2);
                long expiresAtMillis = Long.parseLong(expiresAtText);
                Instant expiresAt = Instant.ofEpochMilli(expiresAtMillis);
                return new LoginSession(userId, sessionId, credentialHash, csrfToken, expiresAt);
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
            String key = sessionKey(userId);
            String sessionIdText = sessionId.toString();
            Long result = sessionRedis.revoke(key, sessionIdText, credentialHash);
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

}
