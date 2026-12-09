package com.liveflow.api.auth.exception;

import com.liveflow.api.auth.controller.LoginController;
import com.liveflow.api.auth.controller.RegisterController;
import com.liveflow.api.auth.controller.CaptchaController;

import com.liveflow.core.auth.captcha.exception.CaptchaStorageException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/**
 * 统一处理取题、登录和注册中的验证码异常。
 *
 * <p>校验未通过返回 400；Redis 不可用或操作结果无法确认返回 503。
 * 不区分题目缺失、答案错误与用途不匹配，也不向客户端暴露底层异常。
 */
@RestControllerAdvice(assignableTypes = {CaptchaController.class, LoginController.class, RegisterController.class})
public class CaptchaExceptionHandler {
    /** 验证码或用途无效，要求客户端重新检查输入或获取题目。 */
    @ExceptionHandler(CaptchaInvalidException.class)
    ResponseEntity<ErrorResponse> invalid() {
        return response(HttpStatus.BAD_REQUEST, "AUTH_CAPTCHA_INVALID");
    }

    /** 存储故障不能当成用户答错；消费结果不确定时客户端应重新取题。 */
    @ExceptionHandler(CaptchaStorageException.class)
    ResponseEntity<ErrorResponse> unavailable() {
        return response(HttpStatus.SERVICE_UNAVAILABLE, "AUTH_SERVICE_UNAVAILABLE");
    }

    /** 统一生成不可缓存的错误响应。 */
    private ResponseEntity<ErrorResponse> response(HttpStatus status, String code) {
        return ResponseEntity.status(status).header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(new ErrorResponse(code));
    }

    /** @param code 客户端可识别的错误码 */
    record ErrorResponse(String code) {}
}
