package com.liveflow.api.room.http.controller;

import com.liveflow.api.room.http.dto.request.SendRoomMessageRequest;
import com.liveflow.api.room.http.dto.response.SendRoomMessageResponse;
import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.room.exception.RoomFailure;
import com.liveflow.core.room.message.exception.RoomMessageFailure;
import com.liveflow.core.room.message.exception.RoomMessagePublishException;
import com.liveflow.core.room.message.exception.RoomMessageRateLimitExceededException;
import com.liveflow.core.room.message.exception.RoomMessageRateLimitStorageException;
import com.liveflow.core.room.message.exception.RoomMessageSequenceStorageException;
import com.liveflow.core.room.message.service.RoomMessageService;
import com.liveflow.core.room.policy.RoomIdPolicy;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.TransactionException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** 弹幕入口；写请求在进入接口前由认证过滤器校验登录会话和 CSRF Token。 */
@RestController
@RequestMapping("/api/v1/rooms")
@Profile("mysql & redis & kafka")
public class RoomMessageController {
    /** 只限制 HTTP 异步等待，不取消 Kafka 的后台投递。 */
    private static final long CONFIRMATION_TIMEOUT_SECONDS = 3;
    /** 编排发送资格检查、序号分配与消息提交。 */
    private final RoomMessageService roomMessageService;

    /** @param roomMessageService 弹幕业务服务 */
    public RoomMessageController(RoomMessageService roomMessageService) {
        this.roomMessageService = roomMessageService;
    }

    /**
     * 提交弹幕，收到 Kafka 确认后返回消息标识和房间序号。
     * @param session 认证过滤器提供的可信会话
     * @param roomId 路径中的标准小写 UUID v4 房间标识
     * @param request 用户提交的正文
     * @return 确认后的 202，或明确未发送 / 结果未知的 503
     */
    @PostMapping(value = "/{roomId}/messages", consumes = MediaType.APPLICATION_JSON_VALUE)
    public CompletableFuture<ResponseEntity<?>> submit(
            @RequestAttribute(name = "com.liveflow.core.auth.session.model.LoginSession") LoginSession session,
            @PathVariable("roomId") String roomId, @RequestBody SendRoomMessageRequest request) {
        UUID parsedRoomId;
        try {
            parsedRoomId = RoomIdPolicy.parse(roomId);
        } catch (IllegalArgumentException failure) {
            return CompletableFuture.completedFuture(
                    ResponseEntity.badRequest().header(HttpHeaders.CACHE_CONTROL, "no-store").build());
        }
        // 发送者身份只取自服务端会话，不接受客户端自行指定。
        // copy 上设置超时，不取消原 Future；HTTP 超时后 Kafka 仍可能确认成功。
        return roomMessageService.submit(parsedRoomId, session.userId(), request.content())
                .copy().orTimeout(CONFIRMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .handle((roomMessage, failure) -> {
                    if (failure != null) {
                        Throwable cause = failure;
                        while (cause instanceof CompletionException && cause.getCause() != null) {
                            cause = cause.getCause();
                        }
                        if (cause instanceof RoomMessagePublishException publishFailure
                                && publishFailure.code() == RoomMessagePublishException.Code.NOT_SENT) {
                            return error(HttpStatus.SERVICE_UNAVAILABLE, "ROOM_MESSAGE_NOT_SENT");
                        }
                        // 超时、未知发布结果等均不代表 Kafka 一定没有收到。
                        return error(HttpStatus.SERVICE_UNAVAILABLE, "ROOM_MESSAGE_SUBMISSION_UNKNOWN");
                    }
                    return ResponseEntity.accepted().header(HttpHeaders.CACHE_CONTROL, "no-store")
                            .body(new SendRoomMessageResponse("accepted", roomMessage.messageId(),
                                    Long.toString(roomMessage.roomSeq())));
                });
    }

    /** 正文错误与房间不存在分别返回 400 和 404。 */
    @ExceptionHandler(RoomMessageFailure.class)
    public ResponseEntity<ErrorResponse> handleMessageFailure(RoomMessageFailure failure) {
        HttpStatus status = switch (failure.code()) {
            case INVALID_CONTENT -> HttpStatus.BAD_REQUEST;
            case ROOM_NOT_FOUND -> HttpStatus.NOT_FOUND;
        };
        return error(status, failure.code().name());
    }

    /** 账号仍在冷却期时返回 429。 */
    @ExceptionHandler(RoomMessageRateLimitExceededException.class)
    public ResponseEntity<ErrorResponse> handleRateLimitExceeded() {
        return error(HttpStatus.TOO_MANY_REQUESTS, "ROOM_MESSAGE_RATE_LIMITED");
    }

    /** 冷却存储不可用或结果未知时返回 503，不绕过限流。 */
    @ExceptionHandler(RoomMessageRateLimitStorageException.class)
    public ResponseEntity<ErrorResponse> handleRateLimitStorageFailure() {
        return error(HttpStatus.SERVICE_UNAVAILABLE, "ROOM_MESSAGE_UNAVAILABLE");
    }

    /** 序号存储故障或结果未知时返回 503。 */
    @ExceptionHandler(RoomMessageSequenceStorageException.class)
    public ResponseEntity<ErrorResponse> handleSequenceStorageFailure() {
        return error(HttpStatus.SERVICE_UNAVAILABLE, "ROOM_MESSAGE_UNAVAILABLE");
    }

    /** 存储异常不能误报为房间不存在。 */
    @ExceptionHandler({RoomFailure.class, DataAccessException.class, TransactionException.class})
    public ResponseEntity<ErrorResponse> handleStorageFailure() {
        return error(HttpStatus.SERVICE_UNAVAILABLE, "ROOM_MESSAGE_UNAVAILABLE");
    }

    /** 构造不可缓存的业务错误响应。 */
    private ResponseEntity<ErrorResponse> error(HttpStatus status, String code) {
        return ResponseEntity.status(status).header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(new ErrorResponse(code));
    }

    /** @param code 客户端可识别的错误码 */
    public record ErrorResponse(String code) {}
}
