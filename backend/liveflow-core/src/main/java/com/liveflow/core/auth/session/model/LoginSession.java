package com.liveflow.core.auth.session.model;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * 服务端保存的认证会话。
 * @param userId 会话所属账号 ID
 * @param sessionId 本次登录的唯一标识
 * @param credentialHash 完整凭证的 SHA-256 摘要
 * @param csrfToken 本次会话绑定的 CSRF Token
 * @param expiresAt 会话绝对截止时间
 */
public record LoginSession(
        long userId,
        UUID sessionId,
        String credentialHash,
        String csrfToken,
        Instant expiresAt
) {
    /** 校验会话身份和凭证信息，避免把不完整的会话交给鉴权流程。 */
    public LoginSession {
        if (userId <= 0) {
            throw new IllegalArgumentException("账号 ID 必须大于 0");
        }
        Objects.requireNonNull(sessionId, "会话 ID 不能为空");
        Objects.requireNonNull(credentialHash, "凭证摘要不能为空");
        Objects.requireNonNull(csrfToken, "CSRF Token 不能为空");
        Objects.requireNonNull(expiresAt, "会话截止时间不能为空");
    }

    /**
     * 判断会话是否到达绝对截止时间。
     * @param now 当前时刻
     * @return 当前时刻等于或晚于截止时间时为 true
     */
    public boolean isExpiredAt(Instant now) {
        return !expiresAt.isAfter(now);
    }

    /** @return 隐藏凭证摘要与 CSRF Token 的字符串表示 */
    @Override
    public String toString() {
        return "LoginSession[userId=" + userId
                + ", sessionId=" + sessionId
                + ", expiresAt=" + expiresAt
                + "]";
    }
}
