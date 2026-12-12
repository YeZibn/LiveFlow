package com.liveflow.api.auth.http;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.liveflow.api.auth.controller.RegisterController;
import com.liveflow.api.auth.filter.AuthRequestFilter;
import com.liveflow.core.auth.account.exception.AccountFailure;
import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.account.model.Username;
import com.liveflow.core.auth.account.persistence.UserRepository;
import com.liveflow.core.auth.account.security.PasswordHasher;
import com.liveflow.core.auth.account.service.AccountService;
import com.liveflow.core.auth.captcha.model.CaptchaPurpose;
import com.liveflow.core.auth.captcha.service.CaptchaService;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/** 验证注册请求经过过滤器和核心用例后的 HTTP 行为。 */
class RegisterControllerTest {
    private final Accounts accounts = new Accounts();
    private final AccountService accountService = new AccountService(accounts, new TestHasher());
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(new RegisterController(accountService, new CaptchaService(new TestCaptchaStore(CaptchaPurpose.REGISTER))))
            .addFilters(new AuthRequestFilter(() -> null, "__Host-lf_session"))
            .build();

    @Test
    void createsAccountAndRejectsDuplicate() throws Exception {
        MockHttpServletResponse created = submit("Alice_01", "ExamplePass1!");
        assertEquals(201, created.getStatus());
        assertTrue(created.getContentAsString().contains("Alice_01"));
        assertTrue(created.getContentAsString().contains("\"userId\":1"));
        assertFalse(created.getContentAsString().contains("ExamplePass1!"));
        assertNull(created.getHeader(HttpHeaders.SET_COOKIE));
        assertEquals("no-store", created.getHeader(HttpHeaders.CACHE_CONTROL));
        assertEquals("hash:ExamplePass1!", accounts.hashes.get("Alice_01"));

        MockHttpServletResponse duplicate = submit("Alice_01", "ExamplePass1!");
        assertEquals(409, duplicate.getStatus());
        assertTrue(duplicate.getContentAsString().contains("USERNAME_ALREADY_EXISTS"));
    }

    @Test
    void invalidInputAndStorageFailureHaveDistinctResponses() throws Exception {
        MockHttpServletResponse invalid = submit("ab", "ExamplePass1!");
        assertEquals(400, invalid.getStatus());
        assertTrue(invalid.getContentAsString().contains("INVALID_REQUEST"));
        assertTrue(accounts.hashes.isEmpty());
        accounts.fail = true;
        MockHttpServletResponse unavailable = submit("Alice_01", "ExamplePass1!");
        assertEquals(503, unavailable.getStatus());
        assertTrue(unavailable.getContentAsString().contains("STORAGE_UNAVAILABLE"));
    }

    @Test
    void rejectsRequestWithoutRequiredHeader() throws Exception {
        MockHttpServletResponse response = mvc.perform(post("/api/v1/auth/register").servletPath("/api/v1/auth/register")
                .contentType("application/json")
                .content("{\"username\":\"Alice_01\",\"password\":\"ExamplePass1!\"}"))
                .andReturn().getResponse();
        assertEquals(403, response.getStatus());
        assertTrue(accounts.hashes.isEmpty());
    }

    private org.springframework.mock.web.MockHttpServletResponse submit(String username, String password) throws Exception {
        return mvc.perform(post("/api/v1/auth/register").servletPath("/api/v1/auth/register")
                .contentType("application/json").header("X-Requested-By", "LiveFlow")
                .content("{\"username\":\"" + username + "\",\"password\":\"" + password + "\",\"captchaId\":\"550e8400-e29b-41d4-a716-446655440000\",\"captchaAnswer\":\"1\"}"))
                .andReturn().getResponse();
    }

    /** 内存实现只用于接口测试，真实唯一约束由 MySQL 测试验证。 */
    private static final class Accounts implements UserRepository {
        private final Map<String, String> hashes = new HashMap<>();
        private boolean fail;
        @Override public UserAccount insert(Username username, String passwordHash) {
            if (fail) throw new AccountFailure(AccountFailure.Code.STORAGE_UNAVAILABLE);
            if (hashes.putIfAbsent(username.value(), passwordHash) != null) {
                throw new AccountFailure(AccountFailure.Code.USERNAME_ALREADY_EXISTS);
            }
            return new UserAccount(hashes.size(), username);
        }
        @Override public Credentials findCredentials(Username username) { return null; }
    }

    /** 实际生产密码编码由基础设施层的 Argon2id 实现完成。 */
    private static final class TestHasher implements PasswordHasher {
        @Override public String hash(String value) { return "hash:" + value; }
        @Override public boolean matches(String value, String hash) { return hash(value).equals(hash); }
    }
}
