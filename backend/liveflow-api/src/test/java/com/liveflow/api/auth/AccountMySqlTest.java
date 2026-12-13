package com.liveflow.api.auth;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.liveflow.LiveFlowApplication;
import com.liveflow.core.auth.account.exception.AccountFailure;
import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.account.service.AccountService;

import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

/** 使用显式提供的 MySQL 测试库验证迁移、账号查询和并发写入。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_MYSQL_INTEGRATION", matches = "true")
class AccountMySqlTest {

    /** 重启应用后仍应保留账号原始拼写及可核验的密码。 */
    @Test
    void migratesAndKeepsExactUsernameAndCredentialsAcrossRestart() {
        String suffix = testSuffix();
        String upper = "Alice_" + suffix;
        String lower = "alice_" + suffix;
        long accountId;

        // 第一次启动应用迁移，第二次启动验证已持久化的账号仍可核对。
        try (ConfigurableApplicationContext context = start()) {
            AccountService accountService = context.getBean(AccountService.class);
            UserAccount first = accountService.create(upper, "Example42!");
            UserAccount second = accountService.create(lower, "Different42!");
            accountId = first.id();
            assertNotEquals(first.id(), second.id());
            assertEquals(upper, first.username().value());
            assertEquals(first, accountService.verifyCredentials(upper, "Example42!"));
            assertEquals(second, accountService.verifyCredentials(lower, "Different42!"));
            assertEquals(AccountFailure.Code.INVALID_CREDENTIALS, assertThrows(AccountFailure.class,
                    () -> accountService.verifyCredentials(lower, "Example42!")).code());
            String stored = context.getBean(JdbcTemplate.class).queryForObject(
                    "SELECT password_hash FROM users WHERE id = ?", String.class, first.id());
            assertTrue(stored.startsWith("$argon2id$"));
            assertNotEquals("Example42!", stored);
        }

        try (ConfigurableApplicationContext context = start()) {
            assertEquals(accountId, context.getBean(AccountService.class)
                    .verifyCredentials(upper, "Example42!").id());
            assertEquals(1, context.getBean(JdbcTemplate.class).queryForObject("""
                    SELECT COUNT(*) FROM flyway_schema_history
                    WHERE script = 'V1__create_users.sql' AND success = 1
                    """, Integer.class));
        }
    }

    /** 并发注册同名账号只能有一次写入成功。 */
    @Test
    void concurrentCreationUsesTheUsernameUniqueIndex() throws Exception {
        String username = "Race_" + testSuffix();
        try (ConfigurableApplicationContext context = start(); ExecutorService executor = Executors.newFixedThreadPool(2)) {
            AccountService accountService = context.getBean(AccountService.class);
            CountDownLatch start = new CountDownLatch(1);
            // 成功时返回 null；失败时返回错误码，便于检查两个并发结果。
            Callable<AccountFailure.Code> create = () -> {
                start.await();
                try {
                    accountService.create(username, "Example42!");
                    return null;
                } catch (AccountFailure failure) {
                    return failure.code();
                }
            };
            Future<AccountFailure.Code> one = executor.submit(create);
            Future<AccountFailure.Code> two = executor.submit(create);
            // 让两个请求经过同一个起跑点，由 MySQL 唯一索引裁决。
            start.countDown();
            AccountFailure.Code first = one.get(15, TimeUnit.SECONDS);
            AccountFailure.Code second = two.get(15, TimeUnit.SECONDS);
            assertEquals(1, (first == null ? 1 : 0) + (second == null ? 1 : 0));
            assertTrue(first == AccountFailure.Code.USERNAME_ALREADY_EXISTS
                    || second == AccountFailure.Code.USERNAME_ALREADY_EXISTS);
            assertEquals(1, context.getBean(JdbcTemplate.class).queryForObject(
                    "SELECT COUNT(*) FROM users WHERE username = ?", Integer.class, username));
        }
    }

    /** 启动使用真实数据库的测试上下文。 */
    private ConfigurableApplicationContext start() {
        return new SpringApplicationBuilder(LiveFlowApplication.class)
                .profiles("mysql")
                .web(WebApplicationType.NONE)
                .run();
    }

    /** 为本轮数据库测试生成独立标识，避免与其他用例冲突。 */
    private String testSuffix() {
        return UUID.randomUUID().toString().substring(0, 12).replace("-", "");
    }
}
