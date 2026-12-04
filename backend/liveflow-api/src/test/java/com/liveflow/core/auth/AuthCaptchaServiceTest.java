package com.liveflow.core.auth;

import com.liveflow.core.auth.captcha.AuthCaptchaService;
import com.liveflow.core.auth.captcha.AuthCaptchaStore;
import com.liveflow.core.auth.captcha.CaptchaPurpose;
import com.liveflow.core.auth.mapper.UserMapper;
import com.liveflow.core.auth.service.AuthService;
import com.liveflow.core.auth.session.AuthSessionStore;
import com.liveflow.core.resilience.AuthRequestLimiter;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

import static com.liveflow.core.auth.AuthFailure.Code.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/** 验证离线算术验证码的纯矢量 SVG 渲染、一次消费语义及认证前置校验顺序。 */
class AuthCaptchaServiceTest {

    @Test
    void issueGeneratesPositiveArithmeticVectorSvgWithoutPlainText() {
        var store = new InMemoryCaptchaStore();
        var issueCalls = new AtomicInteger();
        var limiter = new StubLimiter(issueCalls);
        var service = new AuthCaptchaService(store, limiter, 120);

        for (int i = 0; i < 40; i++) {
            var challenge = service.issue(CaptchaPurpose.LOGIN, "127.0.0.1");
            assertThat(challenge.image()).startsWith("data:image/svg+xml;base64,");
            String svg = new String(
                    Base64.getDecoder().decode(challenge.image().substring("data:image/svg+xml;base64,".length())),
                    StandardCharsets.UTF_8);
            assertThat(svg).startsWith("<svg ").contains("<path ").doesNotContain("<text");

            var stored = store.peek(challenge.captchaId());
            assertThat(stored).isNotNull();
            assertThat(stored.purpose()).isEqualTo(CaptchaPurpose.LOGIN);
            int answer = Integer.parseInt(stored.answer());
            assertThat(answer).isBetween(1, 98);
        }
        assertThat(issueCalls.get()).isEqualTo(40);
    }

    @Test
    void verifyConsumesOnceOnSuccessFailureAndPurposeMismatch() {
        var store = new InMemoryCaptchaStore();
        var service = new AuthCaptchaService(store, new StubLimiter(new AtomicInteger()), 120);

        // 1. 首次正确通过，再次重放被拒。
        var first = service.issue(CaptchaPurpose.LOGIN, "127.0.0.1");
        String firstAnswer = store.peek(first.captchaId()).answer();
        service.verify(CaptchaPurpose.LOGIN, first.captchaId().toString(), firstAnswer);
        var replay = assertThrows(AuthFailure.class,
                () -> service.verify(CaptchaPurpose.LOGIN, first.captchaId().toString(), firstAnswer));
        assertThat(replay.code()).isEqualTo(AUTH_CAPTCHA_INVALID);

        // 2. 首次错答后立即作废，随后再交正确答案依然被拒。
        var second = service.issue(CaptchaPurpose.REGISTER, "127.0.0.1");
        String secondAnswer = store.peek(second.captchaId()).answer();
        String wrongAnswer = secondAnswer.equals("1") ? "2" : "1";
        var wrong = assertThrows(AuthFailure.class,
                () -> service.verify(CaptchaPurpose.REGISTER, second.captchaId().toString(), wrongAnswer));
        assertThat(wrong.code()).isEqualTo(AUTH_CAPTCHA_INVALID);
        var retryCorrect = assertThrows(AuthFailure.class,
                () -> service.verify(CaptchaPurpose.REGISTER, second.captchaId().toString(), secondAnswer));
        assertThat(retryCorrect.code()).isEqualTo(AUTH_CAPTCHA_INVALID);

        // 3. 用途不匹配同样拒绝并作废原题。
        var third = service.issue(CaptchaPurpose.LOGIN, "127.0.0.1");
        String thirdAnswer = store.peek(third.captchaId()).answer();
        var mismatch = assertThrows(AuthFailure.class,
                () -> service.verify(CaptchaPurpose.REGISTER, third.captchaId().toString(), thirdAnswer));
        assertThat(mismatch.code()).isEqualTo(AUTH_CAPTCHA_INVALID);
        assertThat(store.peek(third.captchaId())).isNull();
    }

    @Test
    void invalidCaptchaDoesNotConsumeLoginOrRegistrationRateLimit() {
        var store = new InMemoryCaptchaStore();
        var limiter = mock(AuthRequestLimiter.class);
        var users = mock(UserMapper.class);
        var sessions = mock(AuthSessionStore.class);
        var captchas = new AuthCaptchaService(store, limiter, 120);
        var auth = new AuthService(users, sessions, limiter, captchas);

        var loginFailure = assertThrows(AuthFailure.class,
                () -> auth.login("Alice", "Password!1", UUID.randomUUID().toString(), "42", "127.0.0.1", null));
        assertThat(loginFailure.code()).isEqualTo(AUTH_CAPTCHA_INVALID);
        verify(limiter, never()).checkLoginLimit(anyString(), anyString());
        verify(users, never()).findForLogin(anyString());

        var registerFailure = assertThrows(AuthFailure.class,
                () -> auth.register("Alice", "Password!1", UUID.randomUUID().toString(), "42", "127.0.0.1"));
        assertThat(registerFailure.code()).isEqualTo(AUTH_CAPTCHA_INVALID);
        verify(limiter, never()).checkRegistrationLimit(anyString());
        verify(users, never()).insert(any());
    }

    @Test
    void storeUnavailableFailsClosed() {
        AuthCaptchaStore brokenStore = new AuthCaptchaStore() {
            @Override
            public void save(UUID captchaId, CaptchaPurpose purpose, String answer, Duration ttl) {
                throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
            }

            @Override
            public StoredCaptcha consume(UUID captchaId) {
                throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
            }
        };
        var service = new AuthCaptchaService(brokenStore, new StubLimiter(new AtomicInteger()), 120);

        var issueFailure = assertThrows(AuthFailure.class, () -> service.issue(CaptchaPurpose.LOGIN, "127.0.0.1"));
        assertThat(issueFailure.code()).isEqualTo(AUTH_SERVICE_UNAVAILABLE);

        var verifyFailure = assertThrows(AuthFailure.class,
                () -> service.verify(CaptchaPurpose.LOGIN, UUID.randomUUID().toString(), "10"));
        assertThat(verifyFailure.code()).isEqualTo(AUTH_SERVICE_UNAVAILABLE);
    }

    private static final class InMemoryCaptchaStore implements AuthCaptchaStore {
        private final Map<UUID, StoredCaptcha> entries = new HashMap<>();

        @Override
        public void save(UUID captchaId, CaptchaPurpose purpose, String answer, Duration ttl) {
            entries.put(captchaId, new StoredCaptcha(purpose, answer));
        }

        @Override
        public StoredCaptcha consume(UUID captchaId) {
            return entries.remove(captchaId);
        }

        StoredCaptcha peek(UUID captchaId) {
            return entries.get(captchaId);
        }
    }

    private static final class StubLimiter implements AuthRequestLimiter {
        private final AtomicInteger captchaIssues;

        private StubLimiter(AtomicInteger captchaIssues) {
            this.captchaIssues = captchaIssues;
        }

        @Override
        public void checkLoginLimit(String username, String source) {}

        @Override
        public void checkRegistrationLimit(String source) {}

        @Override
        public void checkAnonymousSessionLimit(String source) {}

        @Override
        public void checkCaptchaIssueLimit(String source) {
            captchaIssues.incrementAndGet();
        }
    }
}
