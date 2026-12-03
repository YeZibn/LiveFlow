package com.liveflow.core.auth.session;

import java.time.Instant;
import java.util.UUID;

/** 管理每个账号唯一的当前认证会话。 */
public interface AuthSessionStore {

    /** 校验已绑定的房间票据或连接所属会话。 */
    void requireCurrent(long userId, UUID sessionId);

    /** 从同一份记录确认凭证、会话和截止时间。 */
    Session authenticate(long userId, String digest);

    /** 原子替换账号的当前会话并设置绝对截止时间。 */
    void replace(Session session, String digest);

    /** 仅在目标与凭证仍匹配时撤销当前会话。 */
    void revoke(long userId, UUID sessionId, String digest);

    /** 按摘要查找未过期的匿名预会话，缺失时返回空。 */
    AnonymousSession findAnonymous(String digest);

    /** 登记一个短期匿名预会话。 */
    void createAnonymous(AnonymousSession session);

    /** 原子消费本次已经过校验的匿名预会话。 */
    void consumeAnonymous(AnonymousSession session);

    record AnonymousSession(String digest, String csrfToken, Instant expiresAt) {
        @Override
        public String toString() {
            return "AnonymousSession[redacted]";
        }
    }

    /** 已确认的会话身份及用于请求校验的令牌。 */
    record Session(long userId, UUID sessionId, Instant expiresAt, String csrfToken) {
        @Override
        public String toString() {
            return "Session[userId=" + userId + ", sessionId=" + sessionId + ", expiresAt=" + expiresAt + "]";
        }
    }
}
