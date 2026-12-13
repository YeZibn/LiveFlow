package com.liveflow.core.auth.account.service;

import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.account.model.Username;
import com.liveflow.core.auth.account.policy.PasswordPolicy;
import com.liveflow.core.auth.account.persistence.UserRepository;
import com.liveflow.core.auth.account.security.PasswordHasher;
import com.liveflow.core.auth.account.exception.AccountFailure;

import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

/** 编排账号创建和密码核对，供后续注册和登录流程复用。 */
@Service
@Profile("mysql")
public class AccountService {
    /** 负责账号插入及凭证查询。 */
    private final UserRepository userRepository;
    /** 负责密码编码与安全比对。 */
    private final PasswordHasher passwordHasher;
    /** 账号缺失时使用的占位哈希，在创建服务时生成一次。 */
    private final String absentAccountHash;

    /**
     * 创建账号用例并准备占位哈希。
     * @param userRepository 负责保存账号和读取密码哈希的仓储
     * @param passwordHasher 负责密码编码和比对的实现
     */
    public AccountService(UserRepository userRepository, PasswordHasher passwordHasher) {
        this.userRepository = userRepository;
        this.passwordHasher = passwordHasher;
        this.absentAccountHash = passwordHasher.hash(UUID.randomUUID().toString());
    }

    /**
     * 校验新账号并持久化密码哈希。
     * @param rawUsername 用户提供的原始账号名
     * @param password 用户设置的原始密码
     * @return 带数据库生成 ID 的账号摘要
     * @throws AccountFailure 输入无效、用户名重名或持久化失败
     */
    public UserAccount create(String rawUsername, String password) {
        Username username = new Username(rawUsername);
        PasswordPolicy.validateNewPassword(password);
        // 编码完成后才访问数据库。并发重名由仓储写入时的唯一约束裁决。
        return userRepository.insert(username, passwordHasher.hash(password));
    }

    /**
     * 使用原样账号名和密码核对凭证。
     * @param rawUsername 用户提供的原始账号名
     * @param password 本次提供的原始密码
     * @return 通过密码核对的账号摘要
     * @throws AccountFailure 输入无效、凭证无效或账号存储不可用
     */
    public UserAccount verifyCredentials(String rawUsername, String password) {
        Username username = new Username(rawUsername);
        PasswordPolicy.validateCredential(password);
        UserRepository.Credentials credentials = userRepository.findCredentials(username);
        // 账号缺失也执行一次哈希比对，保持凭证失败路径的计算量接近。
        String hash = absentAccountHash;
        if (credentials != null && credentials.passwordHash() != null) {
            hash = credentials.passwordHash();
        }
        boolean matches = passwordHasher.matches(password, hash);
        if (!matches || credentials == null) {
            throw new AccountFailure(AccountFailure.Code.INVALID_CREDENTIALS);
        }
        return credentials.account();
    }
}
