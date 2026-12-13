package com.liveflow.core.auth.session.service;

import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.model.SessionCredential;
import com.liveflow.core.auth.session.persistence.SessionRepository;
import com.liveflow.core.auth.session.exception.SessionFailure;
import com.liveflow.core.auth.session.exception.SessionStorageException;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.Objects;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

/**
 * 认证会话用例，负责签发凭证、核验当前会话以及退出会话。
 * 多个应用实例通过 SessionRepository 共享当前会话。
 */
@Service
@Profile("redis")
public class SessionService {
    /** 会话从创建起最多有效 7 天，读取不会延长期限。 */
    private static final Duration SESSION_LIFETIME = Duration.ofDays(7);
    /** 生成不可预测的随机值。 */
    private static final SecureRandom RANDOM = new SecureRandom();
    /** 保存和撤销当前会话的仓储。 */
    private final SessionRepository sessionRepository;
    /** 判断会话到期时间的时钟，测试时可替换。 */
    private final Clock clock;

    /** @param sessionRepository 认证会话的共享存储 */
    @Autowired
    public SessionService(SessionRepository sessionRepository) {
        this(sessionRepository, Clock.systemUTC());
    }

    /**
     * 使用指定时钟，便于验证绝对过期边界。
     * @param sessionRepository 认证会话的共享存储
     * @param clock 计算和检查截止时间使用的时钟
     */
    public SessionService(SessionRepository sessionRepository, Clock clock) {
        this.sessionRepository = Objects.requireNonNull(sessionRepository);
        this.clock = Objects.requireNonNull(clock);
    }

    /**
     * 为已通过身份核对的账号签发会话。
     * 存储确认替换成功后，才向调用方返回完整凭证。
     * @param userId 已通过账号密码核对的账号 ID
     * @return 新会话及浏览器凭证
     * @throws IllegalArgumentException 账号 ID 不为正数
     * @throws SessionFailure 存储不可用或写入结果无法确认
     */
    public IssuedSession issue(long userId) {
        // 浏览器持有随机凭证，服务端保存其摘要。
        SessionCredential credential = SessionCredential.issue(userId);
        Instant expiresAt = clock.instant().truncatedTo(ChronoUnit.MILLIS).plus(SESSION_LIFETIME);
        LoginSession session = new LoginSession(userId, UUID.randomUUID(),
                credential.digest(), randomToken(), expiresAt);
        try {
            sessionRepository.replace(session);
        } catch (SessionStorageException failure) {
            // 写入结果不明时，调用方不能取得新凭证。
            throw new SessionFailure(SessionFailure.Code.AUTH_SERVICE_UNAVAILABLE, failure);
        }
        return new IssuedSession(session, credential);
    }

    /**
     * 根据浏览器凭证核验当前认证会话。
     * @param rawCredential 浏览器提交的完整凭证
     * @return 通过核验的当前会话
     * @throws SessionFailure 凭证缺失、会话失效或存储不可用
     */
    public LoginSession authenticate(String rawCredential) {
        if (rawCredential == null || rawCredential.isEmpty()) {
            throw new SessionFailure(SessionFailure.Code.AUTH_REQUIRED);
        }
        SessionCredential credential;
        try {
            credential = SessionCredential.parse(rawCredential);
        } catch (IllegalArgumentException failure) {
            throw new SessionFailure(SessionFailure.Code.AUTH_SESSION_INACTIVE);
        }
        LoginSession session;
        try {
            // 不存在与存储不可用分别处理。
            session = sessionRepository.findCurrent(credential.userId());
        } catch (SessionStorageException failure) {
            throw new SessionFailure(SessionFailure.Code.AUTH_SERVICE_UNAVAILABLE, failure);
        }
        if (session == null) {
            throw new SessionFailure(SessionFailure.Code.AUTH_SESSION_INACTIVE);
        }
        // 即使 Redis 尚未清理键，到期会话也不能通过认证。
        if (session.isExpiredAt(clock.instant())) {
            throw new SessionFailure(SessionFailure.Code.AUTH_SESSION_INACTIVE);
        }
        byte[] actual = credential.digest().getBytes(StandardCharsets.US_ASCII);
        byte[] expected = session.credentialHash().getBytes(StandardCharsets.US_ASCII);
        if (!MessageDigest.isEqual(actual, expected)) {
            throw new SessionFailure(SessionFailure.Code.AUTH_SESSION_INACTIVE);
        }
        return session;
    }

    /**
     * 复查服务端可信来源提供的会话绑定是否仍为当前有效会话。
     * 此方法不能将客户端自行提交的 userId 和 sessionId 视为身份凭证。
     * @param userId 从可信绑定取得的账号 ID
     * @param sessionId 从可信绑定取得的会话 ID
     * @return 当前有效会话
     * @throws SessionFailure 会话不存在、过期、已替换或存储不可用
     */
    public LoginSession requireCurrent(long userId, UUID sessionId) {
        if (userId <= 0 || sessionId == null) {
            throw new SessionFailure(SessionFailure.Code.AUTH_SESSION_INACTIVE);
        }
        LoginSession current;
        try {
            current = sessionRepository.findCurrent(userId);
        } catch (SessionStorageException failure) {
            throw new SessionFailure(SessionFailure.Code.AUTH_SERVICE_UNAVAILABLE, failure);
        }
        if (current == null || current.isExpiredAt(clock.instant()) || !current.sessionId().equals(sessionId)) {
            throw new SessionFailure(SessionFailure.Code.AUTH_SESSION_INACTIVE);
        }
        return current;
    }

    /**
     * 退出凭证对应的会话。存储层再次原子核对会话 ID 和摘要。
     * @param rawCredential 浏览器提交的完整凭证
     * @return 删除成功时为 true，核验后会话已变化时为 false
     * @throws SessionFailure 凭证无效或存储不可用
     */
    public boolean logout(String rawCredential) {
        LoginSession session = authenticate(rawCredential);
        try {
            // 若期间另一个设备完成登录，条件删除不会撤销新会话。
            return sessionRepository.revokeIfCurrent(session.userId(), session.sessionId(), session.credentialHash());
        } catch (SessionStorageException failure) {
            throw new SessionFailure(SessionFailure.Code.AUTH_SERVICE_UNAVAILABLE, failure);
        }
    }

    /** @return 32 字节随机数的无填充 Base64URL 编码 */
    private static String randomToken() {
        byte[] bytes = new byte[32];
        RANDOM.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    /**
     * 签发成功后的会话和浏览器凭证。
     * @param session 服务端的认证会话
     * @param credential 可交付给浏览器的完整凭证
     */
    public record IssuedSession(LoginSession session, SessionCredential credential) {
        /** @return 不包含凭证原文和 CSRF Token 的字符串 */
        @Override
        public String toString() {
            return "IssuedSession[session=" + session + "]";
        }
    }
}
