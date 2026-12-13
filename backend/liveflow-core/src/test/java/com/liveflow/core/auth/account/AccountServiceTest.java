package com.liveflow.core.auth.account;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.liveflow.core.auth.account.exception.AccountFailure;
import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.account.model.Username;
import com.liveflow.core.auth.account.persistence.UserRepository;
import com.liveflow.core.auth.account.policy.PasswordPolicy;
import com.liveflow.core.auth.account.security.PasswordHasher;
import com.liveflow.core.auth.account.service.AccountService;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

/** 验证账号输入边界，以及找不到账号时的占位哈希核对。 */
class AccountServiceTest {

    /** 拒绝不符合账号字符和长度规则的输入。 */
    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"Ab", "_Alice", "Alice ", " Alice", "爱丽丝", "Alice-A", "A12345678901234567890123456789012"})
    void rejectsInvalidUsernames(String username) {
        invalid(() -> new Username(username));
    }

    /** 检查长度边界内账号保留原始大小写。 */
    @Test
    void keepsOriginalSpellingAtLengthBoundaries() {
        assertEquals("A_1", new Username("A_1").value());
        String longest = "A" + "x".repeat(31);
        assertEquals(longest, new Username(longest).value());
    }

    /** 注册时拒绝不满足新密码策略的输入。 */
    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"Good12!ab", "Good12!abcdefghijklmnopqrs", "good12!abc", "GOOD12!ABC",
            "Goodabc!xx", "Good12abxx", "Good 12!abc", "Good12!ab界"})
    void rejectsInvalidNewPasswords(String password) {
        invalid(() -> PasswordPolicy.validateNewPassword(password));
    }

    /** 分开检查新密码约束和登录凭证字节上限。 */
    @Test
    void validatesCreationLengthAndCredentialByteLengthSeparately() {
        PasswordPolicy.validateNewPassword("Good12!abc");
        PasswordPolicy.validateNewPassword("Aa1!" + "x".repeat(21));
        PasswordPolicy.validateCredential("é".repeat(128));
        invalid(() -> PasswordPolicy.validateCredential("é".repeat(129)));
        invalid(() -> PasswordPolicy.validateCredential(""));
    }

    /** 账号缺失也必须对占位哈希执行一次比对。 */
    @Test
    void absentAccountStillChecksAPasswordHash() {
        AccountFailure unavailable = new AccountFailure(AccountFailure.Code.STORAGE_UNAVAILABLE);
        UserRepository userRepository = new UserRepository() {
            /** 当前场景不应进入该分支，意外调用时立即使测试失败。 */
            @Override
            public UserAccount insert(Username username, String passwordHash) {
                throw new AssertionError("No write expected");
            }

            /** 按账号读取测试凭证，缺失时返回 null。 */
            @Override
            public Credentials findCredentials(Username username) {
                return switch (username.value()) {
                    case "Missing" -> null;
                    case "Offline" -> throw unavailable;
                    default -> new Credentials(new UserAccount(42, username), "stored-hash");
                };
            }
        };
        RecordingHasher recordingHasher = new RecordingHasher();
        AccountService accountService = new AccountService(userRepository, recordingHasher);

        AccountFailure missing = assertThrows(AccountFailure.class, () -> accountService.verifyCredentials("Missing", "attempt"));
        assertEquals(AccountFailure.Code.INVALID_CREDENTIALS, missing.code());
        assertEquals("placeholder-hash", recordingHasher.checkedHash);

        AccountFailure wrong = assertThrows(AccountFailure.class, () -> accountService.verifyCredentials("Alice", "attempt"));
        assertEquals(missing.code(), wrong.code());
        assertEquals("stored-hash", recordingHasher.checkedHash);

        assertSame(unavailable, assertThrows(AccountFailure.class,
                () -> accountService.verifyCredentials("Offline", "attempt")));
        assertEquals(2, recordingHasher.checks);
    }

    /** 验证不合法的账号输入触发预期错误。 */
    private static void invalid(Runnable action) {
        assertEquals(AccountFailure.Code.INVALID_REQUEST, assertThrows(AccountFailure.class, action::run).code());
    }

    /** 记录核验次数和输入摘要，检查账号缺失时的计算路径。 */
    private static final class RecordingHasher implements PasswordHasher {
        /** 记录实际传给核验器的哈希，区分占位值与真实凭证。 */
        private String checkedHash;
        /** 记录调用次数，检查失败路径是否产生额外操作。 */
        private int checks;

        /** 生成仅供测试使用的占位编码，跳过真实密码哈希计算。 */
        @Override
        public String hash(String rawPassword) {
            return "placeholder-hash";
        }

        /** 用测试替身模拟核验结果，不执行真实密码算法。 */
        @Override
        public boolean matches(String rawPassword, String passwordHash) {
            checkedHash = passwordHash;
            checks++;
            return false;
        }
    }
}
