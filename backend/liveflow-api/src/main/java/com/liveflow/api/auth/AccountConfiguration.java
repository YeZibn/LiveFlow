package com.liveflow.api.auth;

import com.liveflow.core.auth.account.AccountService;
import com.liveflow.core.auth.account.PasswordHasher;
import com.liveflow.core.auth.account.UserRepository;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

/** 在 mysql profile 启用时，将账号用例与持久化、哈希实现装配到一起。 */
@Configuration(proxyBeanMethods = false)
@Profile("mysql")
class AccountConfiguration {
    @Bean
    AccountService accountService(UserRepository users, PasswordHasher passwords) {
        return new AccountService(users, passwords);
    }
}
