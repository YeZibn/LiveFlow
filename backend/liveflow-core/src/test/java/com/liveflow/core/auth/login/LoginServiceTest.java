package com.liveflow.core.auth.login;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.liveflow.core.auth.account.exception.AccountFailure;
import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.account.model.Username;
import com.liveflow.core.auth.account.persistence.UserRepository;
import com.liveflow.core.auth.account.security.PasswordHasher;
import com.liveflow.core.auth.account.service.AccountService;
import com.liveflow.core.auth.login.service.LoginService;
import com.liveflow.core.auth.session.exception.SessionFailure;
import com.liveflow.core.auth.session.exception.SessionStorageException;
import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.persistence.SessionRepository;
import com.liveflow.core.auth.session.service.SessionService;

import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

/** 使用内存仓储验证登录编排，真实 Redis 的原子操作由会话存储集成测试验证。 */
class LoginServiceTest {
    /** 测试账号及对应的凭证数据。 */
    private final Accounts accounts = new Accounts();
    /** 供测试读写和核对的会话或业务状态。 */
    private final Sessions sessions = new Sessions();
    /** 当前测试装配的业务组件。 */
    private final SessionService sessionService = new SessionService(sessions);
    /** 当前测试装配的业务组件。 */
    private final LoginService loginService = new LoginService(new AccountService(accounts, new TestHasher()), sessionService);

    /** 只有同时启用数据库与 Redis 配置时才装配登录服务。 */
    @Test
    void springCreatesLoginServiceOnlyWhenBothProfilesAreEnabled() {
        // 用真实组件扫描和内存依赖验证 profile，不需要启动 MySQL 或 Redis。
        for (String[] profiles : new String[][] {
                {}, {"mysql"}, {"redis"}, {"mysql", "redis"}
        }) {
            try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
                context.getEnvironment().setActiveProfiles(profiles);
                context.registerBean(UserRepository.class, () -> accounts);
                context.registerBean(PasswordHasher.class, TestHasher::new);
                context.registerBean(SessionRepository.class, () -> sessions);
                context.scan("com.liveflow.core.auth.account.service",
                        "com.liveflow.core.auth.session.service", "com.liveflow.core.auth.login.service");
                context.refresh();
                boolean mysqlEnabled = java.util.Arrays.asList(profiles).contains("mysql");
                boolean redisEnabled = java.util.Arrays.asList(profiles).contains("redis");
                assertEquals(mysqlEnabled, context.getBeansOfType(AccountService.class).size() == 1);
                assertEquals(redisEnabled, context.getBeansOfType(SessionService.class).size() == 1);
                boolean expected = profiles.length == 2;
                assertEquals(expected, context.getBeansOfType(LoginService.class).size() == 1);
                if (expected) {
                    assertEquals(42, context.getBean(LoginService.class).login("Alice_01", "correct").account().id());
                }
            }
        }
    }

    /** 登录后新会话可用，字符串表示不应泄露敏感字段。 */
    @Test
    void loginIssuesCurrentSessionWithoutExposingSecretsInString() {
        LoginService.LoginResult result = loginService.login("Alice_01", "correct");
        assertEquals(42, result.account().id());
        assertEquals(result.issuedSession().session(),
                sessionService.authenticate(result.issuedSession().credential().value()));
        assertFalse(result.toString().contains(result.issuedSession().credential().value()));
        assertFalse(result.toString().contains(result.issuedSession().session().csrfToken()));
    }

    /** 错误密码与不存在的账号均不得替换原有会话。 */
    @Test
    void invalidPasswordOrMissingAccountDoesNotReplaceExistingSession() {
        SessionService.IssuedSession old = loginService.login("Alice_01", "correct").issuedSession();
        int previousWrites = sessions.writes;
        assertEquals(AccountFailure.Code.INVALID_CREDENTIALS,
                assertThrows(AccountFailure.class, () -> loginService.login("Alice_01", "wrong")).code());
        assertEquals(AccountFailure.Code.INVALID_CREDENTIALS,
                assertThrows(AccountFailure.class, () -> loginService.login("alice_01", "correct")).code());
        assertEquals(previousWrites, sessions.writes);
        assertEquals(old.session(), sessionService.authenticate(old.credential().value()));
    }

    /** 账号存储失败时停止登录流程，不触发会话写入。 */
    @Test
    void accountStorageFailureDoesNotAttemptSessionWrite() {
        accounts.fail = true;
        assertEquals(AccountFailure.Code.STORAGE_UNAVAILABLE,
                assertThrows(AccountFailure.class, () -> loginService.login("Alice_01", "correct")).code());
        assertEquals(0, sessions.writes);
    }

    /** 即使底层已变更，缺少写入确认也不能报告登录成功。 */
    @Test
    void uncertainSessionWriteReturnsFailureEvenWhenStoreHasChanged() {
        // 模拟 Redis 已执行写入，但响应丢失：调用方无法取得新凭证，也不能假设旧会话仍有效。
        SessionService.IssuedSession old = loginService.login("Alice_01", "correct").issuedSession();
        sessions.failAfterWrite = true;
        assertEquals(SessionFailure.Code.AUTH_SERVICE_UNAVAILABLE,
                assertThrows(SessionFailure.class, () -> loginService.login("Alice_01", "correct")).code());
        assertNotEquals(old.session().sessionId(), sessions.current.sessionId());
        assertEquals(SessionFailure.Code.AUTH_SESSION_INACTIVE,
                assertThrows(SessionFailure.class, () -> sessionService.authenticate(old.credential().value())).code());
    }

    /** 再次登录后仅新会话仍可通过核验。 */
    @Test
    void successfulLoginReplacesOldSession() {
        SessionService.IssuedSession old = loginService.login("Alice_01", "correct").issuedSession();
        SessionService.IssuedSession current = loginService.login("Alice_01", "correct").issuedSession();
        assertEquals(SessionFailure.Code.AUTH_SESSION_INACTIVE,
                assertThrows(SessionFailure.class, () -> sessionService.authenticate(old.credential().value())).code());
        assertEquals(current.session(), sessionService.authenticate(current.credential().value()));
    }

    /** 测试替身保留大小写语义；不负责测试真实数据库。 */
    private static final class Accounts implements UserRepository {
        /** 启用后模拟底层操作失败。 */
        private boolean fail;
        /** 当前场景不应进入该分支，意外调用时立即使测试失败。 */
        @Override public UserAccount insert(Username username, String passwordHash) {
            throw new UnsupportedOperationException();
        }
        /** 按账号读取测试凭证，缺失时返回 null。 */
        @Override public Credentials findCredentials(Username username) {
            if (fail) throw new AccountFailure(AccountFailure.Code.STORAGE_UNAVAILABLE);
            if (!username.value().equals("Alice_01")) return null;
            return new Credentials(new UserAccount(42, username), "hash:correct");
        }
    }

    /** 只用于编排测试，实际密码哈希由基础设施层实现。 */
    private static final class TestHasher implements PasswordHasher {
        /** 生成仅供测试使用的占位编码，跳过真实密码哈希计算。 */
        @Override public String hash(String password) { return "hash:" + password; }
        /** 用测试替身模拟核验结果，不执行真实密码算法。 */
        @Override public boolean matches(String password, String hash) { return hash.equals(hash(password)); }
    }

    /** 模拟单账号的当前会话和写入结果不确定的场景。 */
    private static final class Sessions implements SessionRepository {
        /** 供测试读写和核对的会话或业务状态。 */
        private LoginSession current;
        /** 记录调用次数，检查失败路径是否产生额外操作。 */
        private int writes;
        /** 模拟存储已经变更但客户端未收到成功确认。 */
        private boolean failAfterWrite;
        /** 替换测试账号当前会话，供后续认证读取。 */
        @Override public void replace(LoginSession session) {
            writes++;
            current = session;
            if (failAfterWrite) throw new SessionStorageException("无法确认写入结果");
        }
        /** 返回测试中当前有效的会话记录，缺失时返回 null。 */
        @Override public LoginSession findCurrent(long userId) {
            return current != null && current.userId() == userId ? current : null;
        }
        /** 当前场景不应进入该分支，意外调用时立即使测试失败。 */
        @Override public boolean revokeIfCurrent(long userId, UUID sessionId, String credentialHash) {
            throw new UnsupportedOperationException();
        }
    }
}
