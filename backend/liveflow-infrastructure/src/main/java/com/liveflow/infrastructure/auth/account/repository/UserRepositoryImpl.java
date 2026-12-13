package com.liveflow.infrastructure.auth.account.repository;

import com.liveflow.infrastructure.auth.account.dao.UserMapper;

import com.liveflow.core.auth.account.exception.AccountFailure;
import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.account.persistence.UserRepository;
import com.liveflow.core.auth.account.model.Username;
import java.sql.SQLException;
import java.util.regex.Pattern;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Repository;

/** MySQL 账号仓储，负责领域对象与 SQL 结果的转换，以及存储错误映射。 */
@Repository
@Profile("mysql")
class UserRepositoryImpl implements UserRepository {
    /** MySQL 表示唯一键冲突的错误码。 */
    private static final int MYSQL_DUPLICATE_ENTRY = 1062;
    // 驱动返回的索引名可以带前缀，例如 users.uk_users_username。
    /** 用于识别账号重名错误的唯一索引名。 */
    private static final Pattern USERNAME_INDEX =
            Pattern.compile("for key '(?:[^']+\\.)?uk_users_username'$");

    /** 执行账号表 SQL 的 Mapper。 */
    private final UserMapper userMapper;

    /** @param userMapper 账号表 Mapper */
    UserRepositoryImpl(UserMapper userMapper) {
        this.userMapper = userMapper;
    }

    /**
     * 保存账号，并区分用户名冲突和其他存储故障。
     * @param username 已校验的用户名
     * @param passwordHash 已编码的密码哈希
     * @return 包含数据库生成 ID 的账号
     * @throws AccountFailure 用户名重复或存储不可用
     */
    @Override
    public UserAccount insert(Username username, String passwordHash) {
        UserMapper.NewUser newUser = new UserMapper.NewUser(username.value(), passwordHash);
        try {
            int insertedRows = userMapper.insert(newUser);
            if (insertedRows != 1 || newUser.id() == null) {
                throw new AccountFailure(AccountFailure.Code.STORAGE_UNAVAILABLE);
            }
        } catch (DuplicateKeyException failure) {
            // 只将用户名索引冲突映射为重名，其余唯一键错误仍属于存储故障。
            if (failure.getMostSpecificCause() instanceof SQLException sqlException
                    && sqlException.getErrorCode() == MYSQL_DUPLICATE_ENTRY
                    && sqlException.getMessage() != null
                    && USERNAME_INDEX.matcher(sqlException.getMessage()).find()) {
                throw new AccountFailure(AccountFailure.Code.USERNAME_ALREADY_EXISTS);
            }
            throw new AccountFailure(AccountFailure.Code.STORAGE_UNAVAILABLE);
        } catch (DataAccessException failure) {
            throw new AccountFailure(AccountFailure.Code.STORAGE_UNAVAILABLE);
        }
        return new UserAccount(newUser.id(), username);
    }

    /**
     * 根据用户名查询账号凭证；存储故障不能视为账号不存在。
     * @param username 已校验的用户名
     * @return 找到的凭证；账号不存在时返回 null
     * @throws AccountFailure 账号存储不可用
     */
    @Override
    public Credentials findCredentials(Username username) {
        try {
            UserMapper.StoredUser storedUser = userMapper.findCredentials(username.value());
            if (storedUser == null) {
                return null;
            }
            Username storedUsername = new Username(storedUser.username());
            UserAccount account = new UserAccount(storedUser.id(), storedUsername);
            return new Credentials(account, storedUser.passwordHash());
        } catch (DataAccessException failure) {
            throw new AccountFailure(AccountFailure.Code.STORAGE_UNAVAILABLE);
        }
    }
}
