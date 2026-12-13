package com.liveflow.api.auth.http;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.liveflow.api.auth.captcha.image.CaptchaImageRenderer;
import com.liveflow.api.auth.controller.CaptchaController;
import com.liveflow.api.auth.controller.RegisterController;
import com.liveflow.api.auth.exception.CaptchaExceptionHandler;
import com.liveflow.api.auth.filter.AuthRequestFilter;
import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.account.model.Username;
import com.liveflow.core.auth.account.persistence.UserRepository;
import com.liveflow.core.auth.account.security.PasswordHasher;
import com.liveflow.core.auth.account.service.AccountService;
import com.liveflow.core.auth.captcha.exception.CaptchaStorageException;
import com.liveflow.core.auth.captcha.model.CaptchaPurpose;
import com.liveflow.core.auth.captcha.persistence.CaptchaRepository;
import com.liveflow.core.auth.captcha.service.CaptchaService;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/** 验证图片签发、用途隔离、一次性消费及失败时不执行业务操作。 */
class CaptchaFlowTest {
    /** 供测试控制读写结果的存储替身。 */
    private final MemoryCaptchas memoryCaptchas = new MemoryCaptchas();
    /** 当前测试装配的业务组件。 */
    private final CaptchaService captchaService = new CaptchaService(memoryCaptchas);
    /** 测试账号及对应的凭证数据。 */
    private final Accounts accounts = new Accounts();
    /** 当前测试装配的业务组件。 */
    private final AccountService accountService = new AccountService(accounts, new PasswordHasher() {
        /** 生成仅供测试使用的占位编码，跳过真实密码哈希计算。 */
        @Override public String hash(String value) { return "encoded"; }
        /** 用测试替身模拟核验结果，不执行真实密码算法。 */
        @Override public boolean matches(String value, String hash) { return false; }
    });
    /** 模拟 HTTP 请求并断言状态码和响应体。 */
    private final MockMvc mockMvc = MockMvcBuilders.standaloneSetup(
                    new CaptchaController(captchaService, new CaptchaImageRenderer()),
                    new RegisterController(accountService, captchaService))
            .setControllerAdvice(new CaptchaExceptionHandler())
            .addFilters(new AuthRequestFilter(() -> null, "__Host-lf_session"))
            .build();

    /** 正确用途下验证码仅能成功使用一次。 */
    @Test
    void issuedImageCanBeUsedOnceForCorrectPurpose() throws Exception {
        MockHttpServletResponse issued = mockMvc.perform(get("/api/v1/auth/captcha").param("purpose", "register"))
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
        String answer = memoryCaptchas.records.get(UUID.fromString(id)).answer();
        assertEquals(201, register(id, answer).getStatus());
        MockHttpServletResponse replay = register(id, answer);
        assertEquals(400, replay.getStatus());
        assertTrue(replay.getContentAsString().contains("AUTH_CAPTCHA_INVALID"));
        assertEquals(1, accounts.inserts);
    }

    /** 验证码用途不符或存储故障不能创建账号。 */
    @Test
    void wrongPurposeOrStorageFailureDoesNotCreateAccount() throws Exception {
        CaptchaService.CaptchaChallenge challenge = captchaService.issue(CaptchaPurpose.LOGIN);
        String answer = memoryCaptchas.records.get(challenge.captchaId()).answer();
        assertEquals(400, register(challenge.captchaId().toString(), answer).getStatus());
        assertFalse(memoryCaptchas.records.containsKey(challenge.captchaId()));
        memoryCaptchas.fail = true;
        MockHttpServletResponse unavailable = register(UUID.randomUUID().toString(), "1");
        assertEquals(503, unavailable.getStatus());
        assertTrue(unavailable.getContentAsString().contains("AUTH_SERVICE_UNAVAILABLE"));
        assertEquals(0, accounts.inserts);
    }

    /** 使用指定验证码信息执行注册请求。 */
    private MockHttpServletResponse register(String id, String answer) throws Exception {
        String json = "{\"username\":\"Alice_01\",\"password\":\"ExamplePass1!\",\"captchaId\":\""
                + id + "\",\"captchaAnswer\":\"" + answer + "\"}";
        return mockMvc.perform(post("/api/v1/auth/register").servletPath("/api/v1/auth/register")
                .contentType("application/json").header("X-Requested-By", "LiveFlow").content(json))
                .andReturn().getResponse();
    }

    /** 从测试响应中取出后续请求所需的验证码信息。 */
    private static String extract(String input, String expression) {
        Matcher matcher = Pattern.compile(expression).matcher(input);
        assertTrue(matcher.find());
        return matcher.group(1);
    }

    /** 在内存中模拟验证码保存和一次性消费。 */
    private static final class MemoryCaptchas implements CaptchaRepository {
        /** 保存测试写入的数据，便于核对副作用。 */
        private final Map<UUID, StoredCaptcha> records = new HashMap<>();
        /** 启用后模拟底层操作失败。 */
        private boolean fail;
        /** 保存测试数据供后续读取，并按场景模拟失败。 */
        @Override public void save(UUID id, CaptchaPurpose purpose, String answer, Duration ttl) {
            if (fail) throw new CaptchaStorageException("unavailable");
            records.put(id, new StoredCaptcha(purpose, answer));
        }
        /** 按标识取出并移除验证码，重放时无法再次命中。 */
        @Override public StoredCaptcha consume(UUID id) {
            if (fail) throw new CaptchaStorageException("unavailable");
            return records.remove(id);
        }
    }
    /** 用受控账号数据替代持久化，观察凭证查询或写入。 */
    private static final class Accounts implements UserRepository {
        /** 记录调用次数，检查失败路径是否产生额外操作。 */
        private int inserts;
        /** 模拟账号写入结果，隔离真实数据库。 */
        @Override public UserAccount insert(Username username, String passwordHash) {
            inserts++;
            return new UserAccount(inserts, username);
        }
        /** 按账号读取测试凭证，缺失时返回 null。 */
        @Override public Credentials findCredentials(Username username) { return null; }
    }
}
