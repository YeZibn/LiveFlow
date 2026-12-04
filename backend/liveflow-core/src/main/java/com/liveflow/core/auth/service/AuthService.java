package com.liveflow.core.auth.service;

import com.liveflow.core.auth.AuthFailure;
import com.liveflow.core.auth.captcha.AuthCaptchaService;
import com.liveflow.core.auth.captcha.CaptchaPurpose;
import com.liveflow.core.auth.mapper.UserMapper;
import com.liveflow.core.auth.session.AuthSessionStore;
import com.liveflow.core.auth.session.AuthSessionStore.AnonymousSession;
import com.liveflow.core.auth.session.AuthSessionStore.Session;
import com.liveflow.core.resilience.AuthRequestLimiter;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.security.crypto.argon2.Argon2PasswordEncoder;
import org.springframework.stereotype.Service;

import static com.liveflow.core.auth.AuthFailure.Code.*;

/** 统一编排账号注册、密码认证、凭证签发及登录会话变更。 */
@Service
public class AuthService {

    private static final Pattern USERNAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_]{2,31}");
    private static final Pattern REGISTRATION_PASSWORD =
            Pattern.compile("(?=.*[A-Z])(?=.*[a-z])(?=.*[0-9])(?=.*[^A-Za-z0-9])[!-~]{10,25}");

    private final UserMapper users;
    private final AuthSessionStore sessions;
    private final AuthRequestLimiter limits;
    private final AuthCaptchaService captchas;
    private final Argon2PasswordEncoder passwords = new Argon2PasswordEncoder(16, 32, 1, 19456, 2);

    // 缺少账号时也执行同样的密码哈希工作，保持凭证错误路径一致。
    private final String absentAccountHash = passwords.encode(UUID.randomUUID().toString());

    /**
     * 创建认证编排服务并绑定账号存储、会话存储与前置风控组件。
     * @param users 用于创建账号及读取账号和密码哈希的入口
     * @param sessions 当前登录会话的权威仓储
     * @param limits 登录和注册额度裁决
     * @param captchas 注册与登录前置算术验证码服务
     */
    public AuthService(UserMapper users, AuthSessionStore sessions, AuthRequestLimiter limits,
            AuthCaptchaService captchas) {
        this.users = users;
        this.sessions = sessions;
        this.limits = limits;
        this.captchas = captchas;
    }

    /**
     * 创建账号。写入成功后返回账号摘要，登录入口随后建立会话。
     * @param username 用户提供的原样账号名
     * @param password 用户新设置的原始密码
     * @param captchaId 算术题目标识
     * @param captchaAnswer 用户填写的算术答案
     * @param source 可信连接的来源地址
     * @return 已写入的账号 ID 和原样账号名
     * @throws AuthFailure 输入无效、验证码无效、账号重复、限流或无法确认写入
     * @throws DataAccessException 账号存储不可用
     */
    public UserMapper.Account register(String username, String password, String captchaId, String captchaAnswer,
            String source) {
        if (!validUsername(username) || password == null || password.length() < 10 || password.length() > 25
                || !REGISTRATION_PASSWORD.matcher(password).matches()
                || !AuthCaptchaService.validInputs(captchaId, captchaAnswer)) {
            throw new AuthFailure(INVALID_REQUEST);
        }
        // 先核验算术验证码再预留来源额度，避免无效提交消耗限流配额和 Argon2id。
        captchas.verify(CaptchaPurpose.REGISTER, captchaId, captchaAnswer);
        limits.checkRegistrationLimit(source);
        var account = new UserMapper.NewAccount(username, passwords.encode(password));
        try {
            // 直接插入以唯一索引裁决并发注册，避免先查后写产生竞态。
            if (users.insert(account) != 1 || account.id() == null) {
                throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
            }
        } catch (DuplicateKeyException ex) {
            String reason = ex.getMostSpecificCause().getMessage();
            // 只有账号名唯一索引冲突等价于重名，其他重复键错误由通用异常映射处理。
            if (reason != null && (reason.endsWith(".uk_users_username'") || reason.endsWith("'uk_users_username'"))) {
                throw new AuthFailure(AUTH_USERNAME_ALREADY_EXISTS);
            }
            throw ex;
        }
        return new UserMapper.Account(account.id(), username);
    }

    /**
     * 校验密码并将新会话登记为账号唯一的当前会话。
     * @param username 用户提交的 ASCII 用户名
     * @param password 用户提交的原始密码
     * @param captchaId 算术题目标识
     * @param captchaAnswer 用户填写的算术答案
     * @param source 可信连接的来源地址
     * @param anonymous 通过 CSRF 校验的匿名预会话
     * @return 已提交会话的客户端凭证和有效期
     * @throws AuthFailure 输入无效、验证码无效、密码错误、限流或无法确认会话
     * @throws DataAccessException 账号存储不可用
     */
    public Credentials login(String username, String password, String captchaId, String captchaAnswer,
            String source, AnonymousSession anonymous) {
        if (!validUsername(username) || password == null || password.isEmpty()
                || password.getBytes(StandardCharsets.UTF_8).length > 256
                || !AuthCaptchaService.validInputs(captchaId, captchaAnswer)) {
            throw new AuthFailure(INVALID_REQUEST);
        }
        // 先一次性消费算术验证码，再按原样用户名和来源 IP 裁决登录额度。
        captchas.verify(CaptchaPurpose.LOGIN, captchaId, captchaAnswer);
        limits.checkLoginLimit(username, source);
        var account = users.findForLogin(username);
        boolean matches = passwords.matches(password, account == null ? absentAccountHash : account.passwordHash());
        if (account == null || !matches) {
            throw new AuthFailure(AUTH_INVALID_CREDENTIALS);
        }

        Instant expiresAt = Instant.now().truncatedTo(ChronoUnit.MILLIS).plus(Duration.ofDays(7));
        var session = new Session(account.id(), UUID.randomUUID(), expiresAt, SessionCredential.randomValue());
        var credential = SessionCredential.issue(account.id());
        sessions.consumeAnonymous(anonymous);
        sessions.replace(session, credential.digest());
        return new Credentials(session, username, credential.value());
    }

    /** 返回浏览器现有预会话的令牌，缺失时创建一个短期会话。 */
    public AnonymousCredentials anonymousCsrf(String cookie, String source) {
        var existing = findAnonymous(cookie);
        if (existing != null) return new AnonymousCredentials(existing, null);

        limits.checkAnonymousSessionLimit(source);
        String credential = "p1." + SessionCredential.randomValue();
        Instant expiresAt = Instant.now().truncatedTo(ChronoUnit.MILLIS).plus(Duration.ofMinutes(15));
        var issued = new AnonymousSession(SessionCredential.digest(credential), SessionCredential.randomValue(), expiresAt);
        sessions.createAnonymous(issued);
        return new AnonymousCredentials(issued, credential);
    }

    /** 解析预会话 Cookie，并从 Redis 读取仍有效的会话。 */
    public AnonymousSession findAnonymous(String cookie) {
        return SessionCredential.isAnonymous(cookie) ? sessions.findAnonymous(SessionCredential.digest(cookie)) : null;
    }

    /** 新凭证仅在创建时交付，复用时 cookie 为空。 */
    public record AnonymousCredentials(AnonymousSession session, String cookie) {
        @Override
        public String toString() {
            return "AnonymousCredentials[redacted]";
        }
    }

    /** 验证浏览器凭证并返回可信会话身份。 */
    public Session authenticate(String cookie) {
        var credential = SessionCredential.parse(cookie);
        return sessions.authenticate(credential.userId(), credential.digest());
    }

    /** 撤销页面明确指向且仍由此凭证持有的会话。 */
    public void logout(Session session, UUID target, String cookie) {
        if (target == null) {
            throw new AuthFailure(INVALID_REQUEST);
        }
        if (!target.equals(session.sessionId())) {
            throw new AuthFailure(AUTH_SESSION_CHANGED);
        }
        var credential = SessionCredential.parse(cookie);
        if (credential.userId() != session.userId()) {
            throw new AuthFailure(AUTH_SESSION_INACTIVE);
        }
        sessions.revoke(session.userId(), target, credential.digest());
    }

    /**
     * 查询当前调用者自己的账号摘要。
     * @param userId 从已验证会话取得的用户 ID
     * @return 当前用户公开信息
     * @throws AuthFailure 账号已不存在
     * @throws DataAccessException 账号存储不可用
     */
    public UserMapper.Account currentUser(long userId) {
        var account = users.findById(userId);
        if (account == null) {
            throw new AuthFailure(AUTH_SESSION_INACTIVE);
        }
        return account;
    }

    /**
     * 校验账号名的字符集和长度，沿用提交时的大小写。
     * @param username 用户提交的原样账号名
     * @return 满足注册和登录共用的账号格式时为 true
     */
    private static boolean validUsername(String username) {
        return username != null && USERNAME.matcher(username).matches();
    }

    /** 服务内部的会话交付结果，原始凭证只通过 HttpOnly Cookie 交付。 */
    public record Credentials(Session session, String username, String cookie) {
        @Override
        public String toString() {
            return "Credentials[redacted]";
        }
    }
}
