package com.liveflow.api.auth.exception;

import com.liveflow.api.auth.controller.LoginController;
import com.liveflow.core.auth.ratelimit.exception.LoginRateLimitExceededException;
import com.liveflow.core.auth.ratelimit.exception.LoginRateLimitStorageException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** 将登录账号超限和限流存储故障分别映射为 429 与 503。 */
@RestControllerAdvice(assignableTypes = LoginController.class)
public class LoginRateLimitExceptionHandler {
    /** 超限时返回等待秒数，客户端可据此提示用户。 */
    @ExceptionHandler(LoginRateLimitExceededException.class)
    public ResponseEntity<ErrorResponse> handleExceeded(LoginRateLimitExceededException failure) {
        return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                .header(HttpHeaders.RETRY_AFTER, Long.toString(failure.retryAfterSeconds()))
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(new ErrorResponse("AUTH_RATE_LIMITED"));
    }

    /** 存储故障或操作结果不确定时失败关闭，不继续核对密码。 */
    @ExceptionHandler(LoginRateLimitStorageException.class)
    public ResponseEntity<ErrorResponse> handleStorageFailure() {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(new ErrorResponse("AUTH_SERVICE_UNAVAILABLE"));
    }

    /** @param code 客户端可识别的业务错误码 */
    public record ErrorResponse(String code) {}
}
