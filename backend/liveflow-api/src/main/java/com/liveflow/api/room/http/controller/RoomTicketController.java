package com.liveflow.api.room.http.controller;

import com.liveflow.api.room.http.dto.response.RoomTicketResponse;
import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.room.exception.RoomFailure;
import com.liveflow.core.room.policy.RoomIdPolicy;
import com.liveflow.core.room.ticket.exception.RoomTicketFailure;
import com.liveflow.core.room.ticket.exception.RoomTicketStorageException;
import com.liveflow.core.room.ticket.service.RoomTicketService;
import java.util.Objects;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.TransactionException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * 房间 Ticket 签发接口。
 *
 * <p>已登录用户通过此接口获取一次性 Ticket，
 * 后续使用该 Ticket 认证房间 WebSocket 连接。
 *
 * <p>请求进入 Controller 前，认证过滤器会校验登录会话、
 * 客户端提交的 Session ID 和 CSRF Token，
 * 并将通过校验的 {@link LoginSession} 放入请求属性。
 */
@RestController
@RequestMapping("/api/v1/rooms")
@Profile("mysql & redis")
public class RoomTicketController {

    /** 签发和兑换房间 Ticket 的业务服务。 */
    private final RoomTicketService roomTicketService;

    /**
     * 创建房间 Ticket Controller。
     *
     * @param roomTicketService 房间 Ticket 服务
     */
    public RoomTicketController(RoomTicketService roomTicketService) {
        this.roomTicketService = Objects.requireNonNull(
                roomTicketService,
                "Ticket 服务不能为空"
        );
    }

    /**
     * 为当前登录会话签发指定房间的 Ticket。
     *
     * <p>接口不需要请求体。
     * 用户 ID 和 Session ID 从认证过滤器提供的登录会话中取得，
     * 不接受客户端自行指定。
     *
     * <p>房间 ID 必须符合项目的房间标识规则：
     * 标准小写格式的 UUID v4。
     *
     * <p>成功响应包含 Ticket 原文，
     * 因此通过 {@code Cache-Control: no-store} 禁止缓存。
     *
     * @param session 认证过滤器验证后写入请求属性的登录会话
     * @param roomId 客户端请求进入的房间 ID
     * @return Ticket 原文和有效期；房间 ID 格式无效时返回 400
     */
    @PostMapping("/{roomId}/ticket")
    public ResponseEntity<RoomTicketResponse> issue(
            @RequestAttribute(
                    name = "com.liveflow.core.auth.session.model.LoginSession"
            )
            LoginSession session,

            @PathVariable("roomId")
            String roomId
    ) {
        UUID parsedRoomId;

        try {
            // 与房间详情接口使用相同的房间 ID 格式规则。
            parsedRoomId = RoomIdPolicy.parse(roomId);
        } catch (IllegalArgumentException failure) {
            throw new InvalidRoomIdException();
        }

        /*
         * session 来自认证过滤器；
         * Service 会检查房间并保存 Ticket 绑定。
         */
        RoomTicketService.IssuedRoomTicket issued =
                roomTicketService.issue(session, parsedRoomId);

        RoomTicketResponse response = RoomTicketResponse.from(issued);

        return ResponseEntity.ok()
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(response);
    }

    /**
     * 处理格式不符合要求的房间 ID。
     *
     * @return HTTP 400 和 INVALID_REQUEST 错误码
     */
    @ExceptionHandler(InvalidRoomIdException.class)
    public ResponseEntity<ErrorResponse> handleInvalidRoomId() {
        return error(
                HttpStatus.BAD_REQUEST,
                "INVALID_REQUEST"
        );
    }

    /**
     * 将 Ticket 业务错误转换为 HTTP 响应。
     *
     * <p>当前签发流程主要可能产生：
     * <ul>
     *     <li>房间不存在：返回 404；</li>
     *     <li>多次生成的 Ticket 均发生冲突：返回 503。</li>
     * </ul>
     *
     * <p>{@code TICKET_INVALID} 主要用于兑换流程；
     * 这里仍为该错误类型定义明确的映射。
     *
     * @param failure Ticket 业务异常
     * @return 对应的 HTTP 状态码和业务错误码
     */
    @ExceptionHandler(RoomTicketFailure.class)
    public ResponseEntity<ErrorResponse> handleTicketFailure(
            RoomTicketFailure failure
    ) {
        HttpStatus status = switch (failure.code()) {
            case TICKET_INVALID -> HttpStatus.BAD_REQUEST;
            case ROOM_NOT_FOUND -> HttpStatus.NOT_FOUND;
            case TICKET_UNAVAILABLE -> HttpStatus.SERVICE_UNAVAILABLE;
        };

        return error(
                status,
                failure.code().name()
        );
    }

    /**
     * 处理 Ticket 存储故障。
     *
     * <p>Redis 不可用、记录损坏或写入结果无法确认时，
     * 不能向客户端返回 Ticket。
     *
     * @return HTTP 503 和 ROOM_TICKET_UNAVAILABLE 错误码
     */
    @ExceptionHandler(RoomTicketStorageException.class)
    public ResponseEntity<ErrorResponse> handleTicketStorageFailure() {
        return error(
                HttpStatus.SERVICE_UNAVAILABLE,
                "ROOM_TICKET_UNAVAILABLE"
        );
    }

    /**
     * 处理房间服务在查询过程中抛出的业务异常。
     *
     * <p>当前签发流程只通过房间服务查询房间。
     * 房间存储不可用时返回 503；
     * 其他未预期的房间业务异常返回 500。
     *
     * @param failure 房间业务异常
     * @return 对应的 HTTP 状态码和 ROOM_TICKET_UNAVAILABLE 错误码
     */
    @ExceptionHandler(RoomFailure.class)
    public ResponseEntity<ErrorResponse> handleRoomFailure(
            RoomFailure failure
    ) {
        HttpStatus status = failure.code() == RoomFailure.Code.STORAGE_UNAVAILABLE
                ? HttpStatus.SERVICE_UNAVAILABLE
                : HttpStatus.INTERNAL_SERVER_ERROR;

        return error(
                status,
                "ROOM_TICKET_UNAVAILABLE"
        );
    }

    /**
     * 处理底层数据访问或事务故障。
     *
     * <p>此时无法确认依赖操作是否完成，
     * 不能向客户端报告 Ticket 签发成功。
     *
     * @return HTTP 503 和 ROOM_TICKET_UNAVAILABLE 错误码
     */
    @ExceptionHandler({
            DataAccessException.class,
            TransactionException.class
    })
    public ResponseEntity<ErrorResponse> handleDataAccessFailure() {
        return error(
                HttpStatus.SERVICE_UNAVAILABLE,
                "ROOM_TICKET_UNAVAILABLE"
        );
    }

    /**
     * 构造不可缓存的错误响应。
     *
     * <p>只返回客户端可以识别的错误码，
     * 不返回底层异常、Redis 记录或 Ticket 原文。
     *
     * @param status HTTP 状态码
     * @param code 客户端可识别的错误码
     * @return 带错误码的 HTTP 响应
     */
    private ResponseEntity<ErrorResponse> error(
            HttpStatus status,
            String code
    ) {
        return ResponseEntity.status(status)
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(new ErrorResponse(code));
    }

    /**
     * 房间 ID 不符合接口格式要求。
     *
     * <p>该异常只用于 Controller 内部，
     * 由 {@link #handleInvalidRoomId()} 转换为 HTTP 400。
     */
    private static final class InvalidRoomIdException
            extends RuntimeException {
    }

    /**
     * Ticket 接口错误响应。
     *
     * @param code 客户端可识别的错误码
     */
    public record ErrorResponse(String code) {
    }
}
