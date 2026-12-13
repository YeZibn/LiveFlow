package com.liveflow.infrastructure.auth.account.dao;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Options;
import org.apache.ibatis.annotations.Select;

/** 账号表的 SQL 映射，供 MySQL 账号仓储使用。 */
@Mapper
public interface UserMapper {
    /**
     * 插入账号，以数据库 UTC 时钟写入两个时间戳，并回填主键。
     * @param row 原样用户名与已编码的密码
     * @return 插入行数
     */
    @Insert("""
            INSERT INTO users (username, password_hash, created_at, updated_at)
            VALUES (#{username}, #{passwordHash}, UTC_TIMESTAMP(3), UTC_TIMESTAMP(3))
            """)
    @Options(useGeneratedKeys = true, keyProperty = "id")
    int insert(NewUser row);

    /**
     * 使用用户名列的排序规则查询密码核对所需字段。
     * @param username 已校验的原始用户名
     * @return 找到的账号凭证，账号不存在时为 null
     */
    @Select("""
            SELECT id, username, password_hash AS passwordHash
            FROM users WHERE username = #{username}
            """)
    StoredUser findCredentials(String username);

    /** 写入参数，MyBatis 插入成功后将数据库生成的 ID 回填到 id 字段。 */
    final class NewUser {
        /** 内部主键。 */
        private Long id;
        /** 区分大小写的账号名。 */
        private final String username;
        /** 已编码的密码，仅用于存储或核验。 */
        private final String passwordHash;

        /** 暂存待写入的用户名与密码哈希，主键由数据库生成。 */
        public NewUser(String username, String passwordHash) {
            this.username = username;
            this.passwordHash = passwordHash;
        }

        /** 返回插入后回填的主键，尚未回填时为 null。 */
        public Long id() {
            return id;
        }
    }

    /**
     * 凭证查询结果，字符串表示只输出账号 ID。
     * @param id 数据库中的账号主键
     * @param username 数据库保存的用户名原始拼写
     * @param passwordHash 数据库保存的密码编码串
     */
    record StoredUser(long id, String username, String passwordHash) {
        /** 省略密码哈希，防止诊断日志泄露凭证。 */
        @Override
        public String toString() {
            return "StoredUser[id=" + id + "]";
        }
    }
}
