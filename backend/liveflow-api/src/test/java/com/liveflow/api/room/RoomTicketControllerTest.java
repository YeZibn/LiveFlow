package com.liveflow.api.room;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.liveflow.api.auth.filter.AuthRequestFilter;
import com.liveflow.api.room.controller.RoomTicketController;
import com.liveflow.api.room.dto.RoomTicketResponse;
import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.persistence.SessionRepository;
import com.liveflow.core.auth.session.service.SessionService;
import com.liveflow.core.room.model.Room;
import com.liveflow.core.room.persistence.RoomRepository;
import com.liveflow.core.room.service.RoomService;
import com.liveflow.core.room.ticket.exception.RoomTicketStorageException;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import com.liveflow.core.room.ticket.persistence.RoomTicketRepository;
import com.liveflow.core.room.ticket.service.RoomTicketService;
import jakarta.servlet.http.Cookie;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/** 验证 HTTP 认证、CSRF、房间校验和 Ticket 服务之间的完整衔接。 */
class RoomTicketControllerTest {
    private final Sessions store = new Sessions();
    private final SessionService sessions = new SessionService(store);
    private final Rooms rooms = new Rooms();
    private final Tickets tickets = new Tickets();
    private final RoomTicketService service = new RoomTicketService(tickets, new RoomService(rooms), sessions);
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(new RoomTicketController(service))
            .addFilters(new AuthRequestFilter(() -> sessions, "__Host-lf_session"))
            .build();

    @Test
    void issuesTicketBoundToAuthenticatedSessionAndDoesNotLeakInToString() throws Exception {
        SessionService.IssuedSession issued = sessions.issue(42);
        UUID roomId = UUID.randomUUID();
        MockHttpServletResponse response = request(roomId.toString(), issued, issued.session().sessionId().toString(),
                issued.session().csrfToken());
        assertEquals(200, response.getStatus());
        assertEquals("no-store", response.getHeader("Cache-Control"));
        Matcher matcher = Pattern.compile("\\\"ticket\\\":\\\"([^\\\"]+)\\\"").matcher(response.getContentAsString());
        assertTrue(matcher.find());
        String ticket = matcher.group(1);
        assertFalse(new RoomTicketResponse(ticket, 30).toString().contains(ticket));
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(ticket.getBytes(StandardCharsets.US_ASCII)));
        assertEquals(hash, tickets.savedHash);
        assertEquals(new RoomTicketBinding(42, issued.session().sessionId(), roomId), tickets.binding);
        assertEquals(Duration.ofSeconds(30), tickets.ttl);
        assertEquals(tickets.binding, service.redeem(ticket));
    }

    @Test
    void rejectsMissingAuthenticationMismatchCsrfAndInvalidRoom() throws Exception {
        UUID roomId = UUID.randomUUID();
        String path = "/api/v1/rooms/" + roomId + "/ticket";
        assertEquals(401, mvc.perform(post(path).servletPath(path)).andReturn().getResponse().getStatus());
        SessionService.IssuedSession issued = sessions.issue(42);
        assertEquals(409, request(roomId.toString(), issued, UUID.randomUUID().toString(),
                issued.session().csrfToken()).getStatus());
        assertEquals(403, request(roomId.toString(), issued, issued.session().sessionId().toString(), "bad").getStatus());
        MockHttpServletResponse badId = request("bad", issued, issued.session().sessionId().toString(),
                issued.session().csrfToken());
        assertEquals(400, badId.getStatus());
        assertTrue(badId.getContentAsString().contains("INVALID_REQUEST"));
        rooms.exists = false;
        assertEquals(404, request(roomId.toString(), issued, issued.session().sessionId().toString(),
                issued.session().csrfToken()).getStatus());
        assertNull(tickets.savedHash);
    }

    @Test
    void reportsStorageFailureWithoutReturningTicket() throws Exception {
        SessionService.IssuedSession issued = sessions.issue(42);
        tickets.fail = true;
        MockHttpServletResponse response = request(UUID.randomUUID().toString(), issued,
                issued.session().sessionId().toString(), issued.session().csrfToken());
        assertEquals(503, response.getStatus());
        assertTrue(response.getContentAsString().contains("ROOM_TICKET_UNAVAILABLE"));
        assertEquals("no-store", response.getHeader("Cache-Control"));
    }

    private MockHttpServletResponse request(String roomId, SessionService.IssuedSession issued,
            String sessionId, String csrf) throws Exception {
        String path = "/api/v1/rooms/" + roomId + "/ticket";
        return mvc.perform(post(path).servletPath(path)
                .cookie(new Cookie("__Host-lf_session", issued.credential().value()))
                .header("X-Session-Id", sessionId).header("X-CSRF-TOKEN", csrf))
                .andReturn().getResponse();
    }

    private static final class Sessions implements SessionRepository {
        private LoginSession current;
        @Override public void replace(LoginSession session) { current = session; }
        @Override public Optional<LoginSession> findCurrent(long id) {
            return Optional.ofNullable(current).filter(session -> session.userId() == id);
        }
        @Override public boolean revokeIfCurrent(long id, UUID sessionId, String hash) { return false; }
    }
    private static final class Rooms implements RoomRepository {
        private boolean exists = true;
        @Override public Room create(UUID id, long owner, String title) { throw new UnsupportedOperationException(); }
        @Override public Room findByRoomId(UUID id) {
            return exists ? new Room(1, id, 42, "room", Instant.parse("2026-01-01T00:00:00Z")) : null;
        }
    }
    private static final class Tickets implements RoomTicketRepository {
        private String savedHash;
        private RoomTicketBinding binding;
        private Duration ttl;
        private boolean fail;
        @Override public boolean save(String hash, RoomTicketBinding binding, Duration ttl) {
            if (fail) throw new RoomTicketStorageException("unavailable");
            savedHash = hash;
            this.binding = binding;
            this.ttl = ttl;
            return true;
        }
        @Override public RoomTicketBinding consume(String hash) {
            if (!hash.equals(savedHash)) return null;
            savedHash = null;
            return binding;
        }
    }
}
