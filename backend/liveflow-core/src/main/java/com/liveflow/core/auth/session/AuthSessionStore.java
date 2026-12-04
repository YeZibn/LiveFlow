package com.liveflow.core.auth.session;

import com.liveflow.core.auth.AuthFailure;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** 管理每个账号唯一的当前认证会话。 */
public interface AuthSessionStore {

    /** 校验已绑定的房间票据或连接所属会话。 */
    void requireCurrent(long userId, UUID sessionId);

    /**
     * 批量复查多条连接的当前会话状态；默认逐条回退至 requireCurrent，Redis 实现通过 Pipeline 一次往返完成。
     * @param targets 待复查的账号与会话标识列表
     * @return 与输入顺序一一对应的会话状态
     */
    default List<SessionState> checkCurrentBatch(List<SessionTarget> targets) {
        List<SessionState> results = new ArrayList<>(targets.size());
        for (var target : targets) {
            try {
                requireCurrent(target.userId(), target.sessionId());
                results.add(SessionState.ACTIVE);
            } catch (AuthFailure failure) {
                if (failure.code() == AuthFailure.Code.AUTH_SESSION_INACTIVE) {
                    results.add(SessionState.INACTIVE);
                } else if (failure.code() == AuthFailure.Code.AUTH_SESSION_REPLACED) {
                    results.add(SessionState.REPLACED);
                } else {
                    throw failure;
                }
            }
        }
        return results;
    }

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

    enum SessionState { ACTIVE, INACTIVE, REPLACED }

    record SessionTarget(long userId, UUID sessionId) {}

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
