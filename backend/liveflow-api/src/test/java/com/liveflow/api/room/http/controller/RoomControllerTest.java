package com.liveflow.api.room.http.controller;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.liveflow.api.auth.filter.AuthRequestFilter;
import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.persistence.SessionRepository;
import com.liveflow.core.auth.session.service.SessionService;
import com.liveflow.core.room.exception.RoomFailure;
import com.liveflow.core.room.model.Room;
import com.liveflow.core.room.persistence.RoomRepository;
import com.liveflow.core.room.service.RoomService;
import jakarta.servlet.http.Cookie;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/** 验证会话过滤、CSRF、房主身份和房间 HTTP 接口的衔接。 */
class RoomControllerTest {
    /** 供测试读写和核对的会话或业务状态。 */
    private final MemorySessions memorySessions = new MemorySessions();
    /** 供测试读写和核对的会话或业务状态。 */
    private final SessionService sessionService = new SessionService(memorySessions);
    /** 测试房间的本地存储。 */
    private final MemoryRooms memoryRooms = new MemoryRooms();
    /** 模拟 HTTP 请求并断言状态码和响应体。 */
    private final MockMvc mockMvc = MockMvcBuilders.standaloneSetup(new RoomController(new RoomService(memoryRooms)))
            .addFilters(new AuthRequestFilter(() -> sessionService, "__Host-lf_session"))
            .build();

    /** 创建房间必须通过会话和 CSRF 校验，房主取自登录身份。 */
    @Test
    void requiresSessionAndCsrfAndUsesAuthenticatedOwner() throws Exception {
        assertEquals(401, mockMvc.perform(post("/api/v1/rooms").servletPath("/api/v1/rooms")
                .contentType("application/json").content("{\"title\":\"test\"}"))
                .andReturn().getResponse().getStatus());
        SessionService.IssuedSession issued = sessionService.issue(42);
        Cookie cookie = new Cookie("__Host-lf_session", issued.credential().value());
        assertEquals(403, mockMvc.perform(post("/api/v1/rooms").servletPath("/api/v1/rooms")
                .cookie(cookie).header("X-Session-Id", issued.session().sessionId().toString())
                .contentType("application/json").content("{\"title\":\"test\"}"))
                .andReturn().getResponse().getStatus());
        MockHttpServletResponse created = mockMvc.perform(post("/api/v1/rooms").servletPath("/api/v1/rooms")
                .cookie(cookie).header("X-Session-Id", issued.session().sessionId().toString())
                .header("X-CSRF-TOKEN", issued.session().csrfToken()).contentType("application/json")
                .content("{\"title\":\" 直播间 \"}"))
                .andReturn().getResponse();
        assertEquals(201, created.getStatus());
        assertEquals(42, memoryRooms.current.ownerUserId());
        assertEquals("直播间", memoryRooms.current.title());
        assertTrue(created.getContentAsString().contains(memoryRooms.current.roomId().toString()));
        assertEquals("no-store", created.getHeader("Cache-Control"));
        MockHttpServletResponse duplicate = mockMvc.perform(post("/api/v1/rooms").servletPath("/api/v1/rooms")
                .cookie(cookie).header("X-Session-Id", issued.session().sessionId().toString())
                .header("X-CSRF-TOKEN", issued.session().csrfToken()).contentType("application/json")
                .content("{\"title\":\"other\"}"))
                .andReturn().getResponse();
        assertEquals(409, duplicate.getStatus());
        assertTrue(duplicate.getContentAsString().contains("ROOM_ALREADY_EXISTS"));
    }

    /** 查询房间须持有有效会话并提交规范房间标识。 */
    @Test
    void roomReadsRequireLiveSessionAndValidateRoomId() throws Exception {
        UUID roomId = UUID.randomUUID();
        String path = "/api/v1/rooms/" + roomId;
        assertEquals(401, mockMvc.perform(get(path).servletPath(path)).andReturn().getResponse().getStatus());
        SessionService.IssuedSession issued = sessionService.issue(3);
        Cookie cookie = new Cookie("__Host-lf_session", issued.credential().value());
        assertEquals(404, mockMvc.perform(get(path).servletPath(path).cookie(cookie)).andReturn().getResponse().getStatus());
        memoryRooms.current = new Room(1, roomId, 3, "房间", Instant.parse("2026-01-01T00:00:00Z"));
        assertEquals(200, mockMvc.perform(get(path).servletPath(path).cookie(cookie)).andReturn().getResponse().getStatus());
        String invalid = "/api/v1/rooms/not-a-uuid";
        assertEquals(400, mockMvc.perform(get(invalid).servletPath(invalid).cookie(cookie)).andReturn().getResponse().getStatus());
        sessionService.issue(3);
        assertEquals(401, mockMvc.perform(get(path).servletPath(path).cookie(cookie)).andReturn().getResponse().getStatus());
    }

    /** 用内存保存当前登录，便于验证会话替换与失效。 */
    private static final class MemorySessions implements SessionRepository {
        /** 供测试读写和核对的会话或业务状态。 */
        private LoginSession current;
        /** 替换测试账号当前会话，供后续认证读取。 */
        @Override public void replace(LoginSession session) { current = session; }
        /** 返回测试中当前有效的会话记录，缺失时返回 null。 */
        @Override public LoginSession findCurrent(long userId) {
            return current != null && current.userId() == userId ? current : null;
        }
        /** 此场景不执行注销，模拟没有可撤销的会话。 */
        @Override public boolean revokeIfCurrent(long id, UUID sessionId, String hash) { return false; }
    }
    /** 保存测试房间，隔离鉴权流程和数据库访问。 */
    private static final class MemoryRooms implements RoomRepository {
        /** 供测试读写和核对的会话或业务状态。 */
        private Room current;
        /** 构造并保存供后续查询的测试房间。 */
        @Override public Room create(UUID id, long ownerId, String title) {
            if (current != null) throw new RoomFailure(RoomFailure.Code.ROOM_ALREADY_EXISTS);
            current = new Room(1, id, ownerId, title, Instant.parse("2026-01-01T00:00:00Z"));
            return current;
        }
        /** 按对外标识查询测试房间，未找到返回 null。 */
        @Override public Room findByRoomId(UUID id) {
            return current != null && current.roomId().equals(id) ? current : null;
        }
    }
}
