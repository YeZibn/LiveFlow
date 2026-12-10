package com.liveflow.core.auth.login.service;

import com.liveflow.core.auth.account.exception.AccountFailure;
import com.liveflow.core.auth.account.service.AccountService;
import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.session.exception.SessionFailure;
import com.liveflow.core.auth.session.service.SessionService;
import java.util.Objects;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

/**
 * 登录用例：先核对账号和密码，再为通过核验的账号签发认证会话。
 *
 * <p>本类只编排业务流程，不依赖 HTTP、Cookie 或 Redis 等具体技术。
 * 存储由账号和会话服务分别负责，Cookie 由后续 API 层设置。
 * 只有同时启用 mysql 和 redis profile 时才创建该服务，
 * 保留其他模式下无需装配登录依赖即可启动的能力。
 */
@Service
@Profile("mysql & redis")
public final class LoginService {
    /** 负责核对用户名和密码。 */
    private final AccountService accountService;
    /** 负责签发认证会话。 */
    private final SessionService sessionService;

    /**
     * 创建登录用例。
     * @param accountService 用于核对账号和密码的服务
     * @param sessionService 用于签发会话的服务
     */
    public LoginService(AccountService accountService, SessionService sessionService) {
        this.accountService = Objects.requireNonNull(accountService, "账号服务不能为空");
        this.sessionService = Objects.requireNonNull(sessionService, "会话服务不能为空");
    }

    /**
     * 使用用户名和密码登录。
     *
     * <p>账号核对失败时不创建会话；核对成功后才尝试写入新的当前会话。
     * 会话写入结果无法确认时，不向调用方返回新凭证，但存储中的状态可能已变化。
     *
     * @param username 用户输入的用户名，保留原始大小写
     * @param password 用户输入的原始密码
     * @return 账号摘要以及新签发的会话和浏览器凭证
     * @throws AccountFailure 输入无效、凭证错误或账号存储不可用
     * @throws SessionFailure 会话存储不可用或无法确认写入结果
     */
    public LoginResult login(String username, String password) {
        // AccountService 处理输入边界、原样账号查询和密码核对。
        // 账号不存在时也会执行占位哈希校验，并与密码错误返回相同的凭证错误。
        UserAccount account = accountService.verifyCredentials(username, password);

        // 只有密码核对通过才签发会话。签发过程生成随机凭证、会话 ID 和 CSRF Token，
        // 并通过 SessionRepository 替换该账号的当前会话；确认写入成功后才返回结果。
        SessionService.IssuedSession issuedSession = sessionService.issue(account.id());
        return new LoginResult(account, issuedSession);
    }

    /**
     * 内部登录结果，供后续 API 层设置 Cookie，不应直接作为 HTTP 响应。
     * @param account 通过密码核验的账号摘要
     * @param issuedSession 新会话及浏览器凭证
     */
    public record LoginResult(UserAccount account, SessionService.IssuedSession issuedSession) {
        /** @return 不包含会话凭证和 CSRF Token 的字符串 */
        @Override
        public String toString() {
            return "LoginResult[account=" + account + "]";
        }
    }
}
