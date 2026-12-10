package com.liveflow.api.room.controller;

import com.liveflow.api.room.dto.RoomTicketResponse;
import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.room.exception.RoomFailure;
import com.liveflow.core.room.policy.RoomIdPolicy;
import com.liveflow.core.room.ticket.exception.RoomTicketFailure;
import com.liveflow.core.room.ticket.exception.RoomTicketStorageException;
import com.liveflow.core.room.ticket.service.RoomTicketService;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * 为已登录用户签发房间 WebSocket Ticket。
 * 写请求在进入此接口前由认证过滤器校验 Cookie、Session ID 和 CSRF Token。
 */
@RestController
@RequestMapping("/api/v1/rooms")
@Profile("mysql & redis")
public class RoomTicketController {
    private final RoomTicketService roomTicketService;

    /** @param roomTicketService 负责签发和兑换 Ticket 的服务 */
    public RoomTicketController(RoomTicketService roomTicketService) {
        this.roomTicketService = roomTicketService;
    }

    /**
     * 签发房间 Ticket，不需要请求体。
     * @param session 服务端认证过滤器核验的会话，不能由客户端指定
     * @param roomId 标准小写 UUID v4 房间 ID
     * @return Ticket 原文及其有效时长
     */
    @PostMapping("/{roomId}/ticket")
    public ResponseEntity<RoomTicketResponse> issue(
            @RequestAttribute(name = "com.liveflow.core.auth.session.model.LoginSession") LoginSession session,
            @PathVariable("roomId") String roomId) {
        UUID parsedRoomId;
        try {
            // 与房间详情接口共用规则，拒绝非规范房间 ID。
            parsedRoomId = RoomIdPolicy.parse(roomId);
        } catch (IllegalArgumentException failure) {
            throw new InvalidRoomIdException();
        }
        // 身份由过滤器提供，服务会先检查房间，再将绑定写入 Redis。
        RoomTicketService.IssuedTicket issued = roomTicketService.issue(session, parsedRoomId);
        RoomTicketResponse response = new RoomTicketResponse(issued.ticket(), issued.expiresInSeconds());
        // 响应包含短期凭证，不能被浏览器或中间缓存保存。
        return ResponseEntity.ok().header(HttpHeaders.CACHE_CONTROL, "no-store").body(response);
    }

    /** 房间 ID 格式不符合接口约定。 */
    @ExceptionHandler(InvalidRoomIdException.class)
    public ResponseEntity<ErrorResponse> handleInvalidRoomId() {
        return error(HttpStatus.BAD_REQUEST, "INVALID_REQUEST");
    }

    /** 仅将确定的房间不存在映射为 404，其余 Ticket 业务错误按对应状态返回。 */
    @ExceptionHandler(RoomTicketFailure.class)
    public ResponseEntity<ErrorResponse> handleTicketFailure(RoomTicketFailure failure) {
        HttpStatus status = switch (failure.code()) {
            case ROOM_NOT_FOUND -> HttpStatus.NOT_FOUND;
            case TICKET_INVALID -> HttpStatus.BAD_REQUEST;
            case TICKET_UNAVAILABLE -> HttpStatus.SERVICE_UNAVAILABLE;
        };
        return error(status, failure.code().name());
    }

    /** 数据库或 Redis 故障单独返回 503，不能误认为房间不存在。 */
    @ExceptionHandler({RoomTicketStorageException.class, RoomFailure.class, DataAccessException.class})
    public ResponseEntity<ErrorResponse> handleStorageFailure() {
        return error(HttpStatus.SERVICE_UNAVAILABLE, "ROOM_TICKET_UNAVAILABLE");
    }

    /** 返回不可缓存且不包含底层异常的错误响应。 */
    private ResponseEntity<ErrorResponse> error(HttpStatus status, String code) {
        return ResponseEntity.status(status).header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(new ErrorResponse(code));
    }

    /** 请求路径中的房间 ID 不符合规范。 */
    private static final class InvalidRoomIdException extends RuntimeException {}

    /** @param code 客户端可识别的业务错误码 */
    public record ErrorResponse(String code) {}
}
