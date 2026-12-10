package com.liveflow.infrastructure.auth.account.repository;

import com.liveflow.infrastructure.auth.account.dao.UserMapper;

import com.liveflow.core.auth.account.exception.AccountFailure;
import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.account.persistence.UserRepository;
import com.liveflow.core.auth.account.model.Username;
import java.sql.SQLException;
import java.util.Optional;
import java.util.regex.Pattern;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Repository;

/** MySQL 账号仓储，负责领域对象与 SQL 结果的转换，以及存储错误映射。 */
@Repository
@Profile("mysql")
class UserRepositoryImpl implements UserRepository {
    private static final int MYSQL_DUPLICATE_ENTRY = 1062;
    // 驱动返回的索引名可以带前缀，例如 users.uk_users_username。
    private static final Pattern USERNAME_INDEX =
            Pattern.compile("for key '(?:[^']+\\.)?uk_users_username'$");

    private final UserMapper userMapper;

    UserRepositoryImpl(UserMapper userMapper) {
        this.userMapper = userMapper;
    }

    @Override
    public UserAccount insert(Username username, String passwordHash) {
        UserMapper.NewUser row = new UserMapper.NewUser(username.value(), passwordHash);
        try {
            if (userMapper.insert(row) != 1 || row.id() == null) {
                throw new AccountFailure(AccountFailure.Code.STORAGE_UNAVAILABLE);
            }
        } catch (DuplicateKeyException failure) {
            // 只将用户名索引冲突映射为重名，其余唯一键错误仍属于存储故障。
            if (failure.getMostSpecificCause() instanceof SQLException sql
                    && sql.getErrorCode() == MYSQL_DUPLICATE_ENTRY
                    && sql.getMessage() != null
                    && USERNAME_INDEX.matcher(sql.getMessage()).find()) {
                throw new AccountFailure(AccountFailure.Code.USERNAME_ALREADY_EXISTS);
            }
            throw new AccountFailure(AccountFailure.Code.STORAGE_UNAVAILABLE);
        } catch (DataAccessException failure) {
            throw new AccountFailure(AccountFailure.Code.STORAGE_UNAVAILABLE);
        }
        return new UserAccount(row.id(), username);
    }

    @Override
    public Optional<Credentials> findCredentials(Username username) {
        try {
            return Optional.ofNullable(userMapper.findCredentials(username.value()))
                    .map(row -> new Credentials(new UserAccount(row.id(), new Username(row.username())), row.passwordHash()));
        } catch (DataAccessException failure) {
            throw new AccountFailure(AccountFailure.Code.STORAGE_UNAVAILABLE);
        }
    }
}
