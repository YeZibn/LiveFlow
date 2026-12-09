package com.liveflow.core.auth.account.persistence;

import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.account.model.Username;
import com.liveflow.core.auth.account.exception.AccountFailure;

import java.util.Optional;

/** 账号用例依赖的持久化契约。 */
public interface UserRepository {
    /**
     * 持久化新账号，由存储的唯一约束处理同名并发。
     * @param username 已校验的原样用户名
     * @param passwordHash 已编码的密码哈希
     * @return 带存储生成 ID 的账号摘要
     * @throws AccountFailure 用户名重复或账号存储不可用
     */
    UserAccount insert(Username username, String passwordHash);

    /**
     * 按原始拼写读取密码核对所需的数据。
     * @param username 已校验的原样用户名
     * @return 账号存在时返回凭证数据，否则返回空结果
     * @throws AccountFailure 账号存储不可用
     */
    Optional<Credentials> findCredentials(Username username);

    /**
     * 仅在凭证核对路径中使用的数据，字符串表示隐藏密码哈希。
     * @param account 用于返回业务身份的账号摘要
     * @param passwordHash 存储中的密码编码串
     */
    record Credentials(UserAccount account, String passwordHash) {
        @Override
        public String toString() {
            return "Credentials[account=" + account + "]";
        }
    }
}
