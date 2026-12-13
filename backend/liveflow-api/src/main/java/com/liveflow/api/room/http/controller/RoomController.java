package com.liveflow.api.room.http.controller;

import com.liveflow.api.room.http.dto.request.CreateRoomRequest;
import com.liveflow.api.room.http.dto.response.RoomResponse;
import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.room.exception.RoomFailure;
import com.liveflow.core.room.model.Room;
import com.liveflow.core.room.policy.RoomIdPolicy;
import com.liveflow.core.room.service.RoomService;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.TransactionException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** 房间创建与详情接口；会话身份由认证过滤器核验并写入请求属性。 */
@RestController
@RequestMapping("/api/v1/rooms")
@Profile("mysql & redis")
public class RoomController {
    /** 负责房间创建或查询的业务服务。 */
    private final RoomService roomService;

    /** @param roomService 房间创建与查询用例 */
    public RoomController(RoomService roomService) {
        this.roomService = roomService;
    }

    /**
     * 为当前认证账号创建房间。
     * @param session 过滤器核验的当前会话，不从请求体获取房主 ID
     * @param request 用户提交的房间标题
     * @return 已保存的对外房间摘要
     */
    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<RoomResponse> create(
            @RequestAttribute(name = "com.liveflow.core.auth.session.model.LoginSession") LoginSession session,
            @RequestBody CreateRoomRequest request) {
        Room room = roomService.create(session.userId(), request.title());
        return ResponseEntity.status(HttpStatus.CREATED).header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(RoomResponse.from(room));
    }

    /**
     * 查询已登录用户可访问的房间详情。
     * @param session 过滤器核验的当前会话；缺失时请求不会被放行
     * @param roomId 对外房间 UUID v4，要求标准小写形式
     * @return 房间摘要；格式非法为 400，不存在为 404
     */
    @GetMapping("/{roomId}")
    public ResponseEntity<RoomResponse> read(
            @RequestAttribute(name = "com.liveflow.core.auth.session.model.LoginSession") LoginSession session,
            @PathVariable("roomId") String roomId) {
        UUID parsed;
        try {
            parsed = RoomIdPolicy.parse(roomId);
        } catch (IllegalArgumentException failure) {
            return ResponseEntity.badRequest().header(HttpHeaders.CACHE_CONTROL, "no-store").build();
        }
        Room room = roomService.findByRoomId(parsed);
        if (room == null) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).header(HttpHeaders.CACHE_CONTROL, "no-store").build();
        }
        return ResponseEntity.ok().header(HttpHeaders.CACHE_CONTROL, "no-store").body(RoomResponse.from(room));
    }

    /** 标题错误、已有房间和存储故障分别转换为 HTTP 响应。 */
    @ExceptionHandler(RoomFailure.class)
    public ResponseEntity<ErrorResponse> roomFailure(RoomFailure failure) {
        HttpStatus status = switch (failure.code()) {
            case INVALID_TITLE -> HttpStatus.BAD_REQUEST;
            case ROOM_ALREADY_EXISTS -> HttpStatus.CONFLICT;
            case ROOM_ID_CONFLICT, STORAGE_UNAVAILABLE -> HttpStatus.SERVICE_UNAVAILABLE;
        };
        return error(status, failure.code().name());
    }

    /** 事务开始或提交失败时不能确认创建结果，单独按存储不可用处理。 */
    @ExceptionHandler({TransactionException.class, DataAccessException.class})
    public ResponseEntity<ErrorResponse> storageFailure() {
        return error(HttpStatus.SERVICE_UNAVAILABLE, "STORAGE_UNAVAILABLE");
    }

    /** 将业务失败映射为客户端可识别的状态和错误码。 */
    private ResponseEntity<ErrorResponse> error(HttpStatus status, String code) {
        return ResponseEntity.status(status).header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(new ErrorResponse(code));
    }

    /** @param code 业务错误码 */
    public record ErrorResponse(String code) {}
}
