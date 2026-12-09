package com.liveflow.api.room;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.liveflow.api.auth.filter.AuthRequestFilter;
import com.liveflow.api.room.controller.RoomController;
import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.persistence.SessionRepository;
import com.liveflow.core.auth.session.service.SessionService;
import com.liveflow.core.room.exception.RoomFailure;
import com.liveflow.core.room.model.Room;
import com.liveflow.core.room.persistence.RoomRepository;
import com.liveflow.core.room.service.RoomService;
import jakarta.servlet.http.Cookie;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/** 验证会话过滤、CSRF、房主身份和房间 HTTP 接口的衔接。 */
class RoomControllerTest {
    private final MemorySessions sessionStore = new MemorySessions();
    private final SessionService sessions = new SessionService(sessionStore);
    private final MemoryRooms roomStore = new MemoryRooms();
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(new RoomController(new RoomService(roomStore)))
            .addFilters(new AuthRequestFilter(() -> sessions, "__Host-lf_session"))
            .build();

    @Test
    void requiresSessionAndCsrfAndUsesAuthenticatedOwner() throws Exception {
        assertEquals(401, mvc.perform(post("/api/v1/rooms").servletPath("/api/v1/rooms")
                .contentType("application/json").content("{\"title\":\"test\"}"))
                .andReturn().getResponse().getStatus());
        SessionService.IssuedSession issued = sessions.issue(42);
        Cookie cookie = new Cookie("__Host-lf_session", issued.credential().value());
        assertEquals(403, mvc.perform(post("/api/v1/rooms").servletPath("/api/v1/rooms")
                .cookie(cookie).header("X-Session-Id", issued.session().sessionId().toString())
                .contentType("application/json").content("{\"title\":\"test\"}"))
                .andReturn().getResponse().getStatus());
        MockHttpServletResponse created = mvc.perform(post("/api/v1/rooms").servletPath("/api/v1/rooms")
                .cookie(cookie).header("X-Session-Id", issued.session().sessionId().toString())
                .header("X-CSRF-TOKEN", issued.session().csrfToken()).contentType("application/json")
                .content("{\"title\":\" 直播间 \"}"))
                .andReturn().getResponse();
        assertEquals(201, created.getStatus());
        assertEquals(42, roomStore.current.ownerUserId());
        assertEquals("直播间", roomStore.current.title());
        assertTrue(created.getContentAsString().contains(roomStore.current.roomId().toString()));
        assertEquals("no-store", created.getHeader("Cache-Control"));
        MockHttpServletResponse duplicate = mvc.perform(post("/api/v1/rooms").servletPath("/api/v1/rooms")
                .cookie(cookie).header("X-Session-Id", issued.session().sessionId().toString())
                .header("X-CSRF-TOKEN", issued.session().csrfToken()).contentType("application/json")
                .content("{\"title\":\"other\"}"))
                .andReturn().getResponse();
        assertEquals(409, duplicate.getStatus());
        assertTrue(duplicate.getContentAsString().contains("ROOM_ALREADY_EXISTS"));
    }

    @Test
    void roomReadsRequireLiveSessionAndValidateRoomId() throws Exception {
        UUID roomId = UUID.randomUUID();
        String path = "/api/v1/rooms/" + roomId;
        assertEquals(401, mvc.perform(get(path).servletPath(path)).andReturn().getResponse().getStatus());
        SessionService.IssuedSession issued = sessions.issue(3);
        Cookie cookie = new Cookie("__Host-lf_session", issued.credential().value());
        assertEquals(404, mvc.perform(get(path).servletPath(path).cookie(cookie)).andReturn().getResponse().getStatus());
        roomStore.current = new Room(1, roomId, 3, "房间", Instant.parse("2026-01-01T00:00:00Z"));
        assertEquals(200, mvc.perform(get(path).servletPath(path).cookie(cookie)).andReturn().getResponse().getStatus());
        String invalid = "/api/v1/rooms/not-a-uuid";
        assertEquals(400, mvc.perform(get(invalid).servletPath(invalid).cookie(cookie)).andReturn().getResponse().getStatus());
        sessions.issue(3);
        assertEquals(401, mvc.perform(get(path).servletPath(path).cookie(cookie)).andReturn().getResponse().getStatus());
    }

    private static final class MemorySessions implements SessionRepository {
        private LoginSession current;
        @Override public void replace(LoginSession session) { current = session; }
        @Override public Optional<LoginSession> findCurrent(long userId) {
            return Optional.ofNullable(current).filter(session -> session.userId() == userId);
        }
        @Override public boolean revokeIfCurrent(long id, UUID sessionId, String hash) { return false; }
    }
    private static final class MemoryRooms implements RoomRepository {
        private Room current;
        @Override public Room create(UUID id, long ownerId, String title) {
            if (current != null) throw new RoomFailure(RoomFailure.Code.ROOM_ALREADY_EXISTS);
            current = new Room(1, id, ownerId, title, Instant.parse("2026-01-01T00:00:00Z"));
            return current;
        }
        @Override public Room findByRoomId(UUID id) {
            return current != null && current.roomId().equals(id) ? current : null;
        }
    }
}
