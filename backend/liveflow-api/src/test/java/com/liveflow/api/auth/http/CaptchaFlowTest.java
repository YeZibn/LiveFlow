package com.liveflow.api.auth.http;

import com.liveflow.api.auth.controller.RegisterController;
import com.liveflow.api.auth.controller.CaptchaController;
import com.liveflow.api.auth.exception.CaptchaExceptionHandler;
import com.liveflow.api.auth.filter.AuthRequestFilter;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.liveflow.core.auth.account.service.AccountService;
import com.liveflow.core.auth.account.security.PasswordHasher;
import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.account.persistence.UserRepository;
import com.liveflow.core.auth.account.model.Username;
import com.liveflow.core.auth.captcha.model.CaptchaPurpose;
import com.liveflow.core.auth.captcha.service.CaptchaService;
import com.liveflow.core.auth.captcha.exception.CaptchaStorageException;
import com.liveflow.core.auth.captcha.persistence.CaptchaRepository;
import com.liveflow.infrastructure.auth.captcha.image.CaptchaImageRenderer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/** 验证图片签发、用途隔离、一次性消费及失败时不执行业务操作。 */
class CaptchaFlowTest {
    private final MemoryCaptchas store = new MemoryCaptchas();
    private final CaptchaService service = new CaptchaService(store);
    private final Accounts accounts = new Accounts();
    private final AccountService accountService = new AccountService(accounts, new PasswordHasher() {
        @Override public String hash(String value) { return "encoded"; }
        @Override public boolean matches(String value, String hash) { return false; }
    });
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(
                    new CaptchaController(service, new CaptchaImageRenderer()),
                    new RegisterController(accountService, service))
            .setControllerAdvice(new CaptchaExceptionHandler())
            .addFilters(new AuthRequestFilter(() -> null, "__Host-lf_session"))
            .build();

    @Test
    void issuedImageCanBeUsedOnceForCorrectPurpose() throws Exception {
        MockHttpServletResponse issued = mvc.perform(get("/api/v1/auth/captcha").param("purpose", "register"))
                .andReturn().getResponse();
        assertEquals(200, issued.getStatus());
        assertEquals("no-store", issued.getHeader("Cache-Control"));
        String body = issued.getContentAsString();
        String id = extract(body, "\\\"captchaId\\\":\\\"([^\\\"]+)\\\"");
        String image = extract(body, "data:image/svg\\+xml;base64,([^\\\"]+)");
        String svg = new String(Base64.getDecoder().decode(image), StandardCharsets.UTF_8);
        assertTrue(svg.contains("<svg"));
        assertTrue(svg.contains("<path"));
        assertFalse(svg.contains("<text"));
        String answer = store.records.get(UUID.fromString(id)).answer();
        assertEquals(201, register(id, answer).getStatus());
        MockHttpServletResponse replay = register(id, answer);
        assertEquals(400, replay.getStatus());
        assertTrue(replay.getContentAsString().contains("AUTH_CAPTCHA_INVALID"));
        assertEquals(1, accounts.inserts);
    }

    @Test
    void wrongPurposeOrStorageFailureDoesNotCreateAccount() throws Exception {
        CaptchaService.CaptchaChallenge challenge = service.issue(CaptchaPurpose.LOGIN);
        String answer = store.records.get(challenge.captchaId()).answer();
        assertEquals(400, register(challenge.captchaId().toString(), answer).getStatus());
        assertFalse(store.records.containsKey(challenge.captchaId()));
        store.fail = true;
        MockHttpServletResponse unavailable = register(UUID.randomUUID().toString(), "1");
        assertEquals(503, unavailable.getStatus());
        assertTrue(unavailable.getContentAsString().contains("AUTH_SERVICE_UNAVAILABLE"));
        assertEquals(0, accounts.inserts);
    }

    private MockHttpServletResponse register(String id, String answer) throws Exception {
        String json = "{\"username\":\"Alice_01\",\"password\":\"ExamplePass1!\",\"captchaId\":\""
                + id + "\",\"captchaAnswer\":\"" + answer + "\"}";
        return mvc.perform(post("/api/v1/auth/register").servletPath("/api/v1/auth/register")
                .contentType("application/json").header("X-Requested-By", "LiveFlow").content(json))
                .andReturn().getResponse();
    }

    private static String extract(String input, String expression) {
        Matcher matcher = Pattern.compile(expression).matcher(input);
        assertTrue(matcher.find());
        return matcher.group(1);
    }

    private static final class MemoryCaptchas implements CaptchaRepository {
        private final Map<UUID, StoredCaptcha> records = new HashMap<>();
        private boolean fail;
        @Override public void save(UUID id, CaptchaPurpose purpose, String answer, Duration ttl) {
            if (fail) throw new CaptchaStorageException("unavailable");
            records.put(id, new StoredCaptcha(purpose, answer));
        }
        @Override public StoredCaptcha consume(UUID id) {
            if (fail) throw new CaptchaStorageException("unavailable");
            return records.remove(id);
        }
    }
    private static final class Accounts implements UserRepository {
        private int inserts;
        @Override public UserAccount insert(Username username, String passwordHash) {
            inserts++;
            return new UserAccount(inserts, username);
        }
        @Override public Optional<Credentials> findCredentials(Username username) { return Optional.empty(); }
    }
}
