package com.liveflow.core.auth.account;

import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.account.model.Username;
import com.liveflow.core.auth.account.service.AccountService;
import com.liveflow.core.auth.account.policy.PasswordPolicy;
import com.liveflow.core.auth.account.persistence.UserRepository;
import com.liveflow.core.auth.account.security.PasswordHasher;
import com.liveflow.core.auth.account.exception.AccountFailure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

/** 验证账号输入边界，以及找不到账号时的占位哈希核对。 */
class AccountServiceTest {

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"Ab", "_Alice", "Alice ", " Alice", "爱丽丝", "Alice-A", "A12345678901234567890123456789012"})
    void rejectsInvalidUsernames(String username) {
        invalid(() -> new Username(username));
    }

    @Test
    void keepsOriginalSpellingAtLengthBoundaries() {
        assertEquals("A_1", new Username("A_1").value());
        String longest = "A" + "x".repeat(31);
        assertEquals(longest, new Username(longest).value());
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"Good12!ab", "Good12!abcdefghijklmnopqrs", "good12!abc", "GOOD12!ABC",
            "Goodabc!xx", "Good12abxx", "Good 12!abc", "Good12!ab界"})
    void rejectsInvalidNewPasswords(String password) {
        invalid(() -> PasswordPolicy.validateNewPassword(password));
    }

    @Test
    void validatesCreationLengthAndCredentialByteLengthSeparately() {
        PasswordPolicy.validateNewPassword("Good12!abc");
        PasswordPolicy.validateNewPassword("Aa1!" + "x".repeat(21));
        PasswordPolicy.validateCredential("é".repeat(128));
        invalid(() -> PasswordPolicy.validateCredential("é".repeat(129)));
        invalid(() -> PasswordPolicy.validateCredential(""));
    }

    @Test
    void absentAccountStillChecksAPasswordHash() {
        var unavailable = new AccountFailure(AccountFailure.Code.STORAGE_UNAVAILABLE);
        UserRepository users = new UserRepository() {
            @Override
            public UserAccount insert(Username username, String passwordHash) {
                throw new AssertionError("No write expected");
            }

            @Override
            public Optional<Credentials> findCredentials(Username username) {
                return switch (username.value()) {
                    case "Missing" -> Optional.empty();
                    case "Offline" -> throw unavailable;
                    default -> Optional.of(new Credentials(new UserAccount(42, username), "stored-hash"));
                };
            }
        };
        var passwords = new RecordingHasher();
        var accounts = new AccountService(users, passwords);

        var missing = assertThrows(AccountFailure.class, () -> accounts.verifyCredentials("Missing", "attempt"));
        assertEquals(AccountFailure.Code.INVALID_CREDENTIALS, missing.code());
        assertEquals("placeholder-hash", passwords.checkedHash);

        var wrong = assertThrows(AccountFailure.class, () -> accounts.verifyCredentials("Alice", "attempt"));
        assertEquals(missing.code(), wrong.code());
        assertEquals("stored-hash", passwords.checkedHash);

        assertSame(unavailable, assertThrows(AccountFailure.class,
                () -> accounts.verifyCredentials("Offline", "attempt")));
        assertEquals(2, passwords.checks);
    }

    private static void invalid(Runnable action) {
        assertEquals(AccountFailure.Code.INVALID_REQUEST, assertThrows(AccountFailure.class, action::run).code());
    }

    private static final class RecordingHasher implements PasswordHasher {
        private String checkedHash;
        private int checks;

        @Override
        public String hash(String rawPassword) {
            return "placeholder-hash";
        }

        @Override
        public boolean matches(String rawPassword, String passwordHash) {
            checkedHash = passwordHash;
            checks++;
            return false;
        }
    }
}
