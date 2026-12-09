package com.liveflow.api.auth.controller;

import com.liveflow.api.auth.dto.RegisterRequest;
import com.liveflow.api.auth.dto.RegisterResponse;
import com.liveflow.api.auth.exception.CaptchaInvalidException;
import com.liveflow.api.auth.filter.AuthRequestFilter;

import com.liveflow.core.auth.account.exception.AccountFailure;
import com.liveflow.core.auth.account.service.AccountService;
import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.captcha.model.CaptchaPurpose;
import com.liveflow.core.auth.captcha.service.CaptchaService;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * 注册 HTTP 接口。
 *
 * <p>负责接收注册请求、调用账号用例并组织 HTTP 响应。
 * 用户名和密码校验、密码编码以及账号保存由 AccountService 负责。
 * 注册依赖 MySQL 保存账号和 Redis 校验验证码，因此需要同时启用两个 profile。
 */
@RestController
@RequestMapping("/api/v1/auth")
@Profile("mysql & redis")
public class RegisterController {
    /** 负责创建账号和核对凭证。 */
    private final AccountService accountService;
    /** 消费并校验注册用途的验证码。 */
    private final CaptchaService captchaService;

    /**
     * Spring 创建 Controller 时自动注入账号服务。
     * @param accountService 账号用例
     * @param captchaService 验证码用例
     */
    public RegisterController(AccountService accountService, CaptchaService captchaService) {
        this.accountService = accountService;
        this.captchaService = captchaService;
    }

    /**
     * 创建一个新账号。
     *
     * <p>请求到达这里之前，AuthRequestFilter 检查 JSON 和固定请求头，
     * 跨源请求还会经过 CORS 过滤器的检查。
     *
     * @param request 浏览器提交的用户名和密码
     * @return 新账号的 ID 和用户名
     */
    @PostMapping(value = "/register", consumes = MediaType.APPLICATION_JSON_VALUE,
            produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<RegisterResponse> register(@RequestBody RegisterRequest request) {
        // 在密码编码及数据库写入之前消费验证码；后续注册失败也需要重新取题。
        if (!captchaService.verify(CaptchaPurpose.REGISTER, request.captchaId(), request.captchaAnswer())) {
            throw new CaptchaInvalidException();
        }
        // 核心用例负责校验用户名和新密码、编码密码并保存账号；
        // 同名并发由数据库唯一约束裁决。
        UserAccount account = accountService.create(request.username(), request.password());

        // 只返回账号摘要，不返回原始密码或密码哈希，也不创建登录会话。
        RegisterResponse response = new RegisterResponse(account.id(), account.username().value());
        return ResponseEntity.status(HttpStatus.CREATED)
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(response);
    }

    /**
     * 将账号用例错误转换为 HTTP 响应，不暴露底层数据库异常。
     * @param failure 账号用例异常
     * @return 对应的状态码和业务错误码
     */
    @ExceptionHandler(AccountFailure.class)
    public ResponseEntity<ErrorResponse> handleAccountFailure(AccountFailure failure) {
        HttpStatus status = switch (failure.code()) {
            case INVALID_REQUEST -> HttpStatus.BAD_REQUEST;
            case USERNAME_ALREADY_EXISTS -> HttpStatus.CONFLICT;
            case STORAGE_UNAVAILABLE -> HttpStatus.SERVICE_UNAVAILABLE;
            // 注册不核对登录凭证，但仍完整映射账号错误枚举。
            case INVALID_CREDENTIALS -> HttpStatus.UNAUTHORIZED;
        };
        return ResponseEntity.status(status)
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(new ErrorResponse(failure.code().name()));
    }

    /** @param code 客户端可识别的业务错误码 */
    public record ErrorResponse(String code) {}
}
