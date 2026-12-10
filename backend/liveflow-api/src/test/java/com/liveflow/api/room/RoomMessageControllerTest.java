package com.liveflow.api.room;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;

import com.liveflow.api.auth.filter.AuthRequestFilter;
import com.liveflow.api.room.controller.RoomMessageController;
import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.persistence.SessionRepository;
import com.liveflow.core.auth.session.service.SessionService;
import com.liveflow.core.room.message.model.RoomMessage;
import com.liveflow.core.room.message.exception.RoomMessageRateLimitStorageException;
import com.liveflow.core.room.message.exception.RoomMessageSequenceStorageException;
import com.liveflow.core.room.message.exception.RoomMessagePublishException;
import com.liveflow.core.room.message.persistence.RoomMessagePublisher;
import com.liveflow.core.room.message.persistence.RoomMessageRateLimitRepository;
import com.liveflow.core.room.message.persistence.RoomMessageSequenceRepository;
import com.liveflow.core.room.message.service.RoomMessageService;
import com.liveflow.core.room.model.Room;
import com.liveflow.core.room.persistence.RoomRepository;
import com.liveflow.core.room.service.RoomService;
import jakarta.servlet.http.Cookie;
import java.time.Instant;
import java.time.Duration;
import java.util.HashSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/** 验证弹幕入口与已有认证过滤器、房间查询和正文校验的衔接。 */
class RoomMessageControllerTest {
    private final MemorySessions sessionStore = new MemorySessions();
    private final SessionService sessions = new SessionService(sessionStore);
    private final MemoryRooms roomStore = new MemoryRooms();
    private final MemoryRateLimits rateLimits = new MemoryRateLimits();
    private final MemorySequences sequences = new MemorySequences();
    private final FakePublisher publisher = new FakePublisher();
    private final RoomMessageService messages = new RoomMessageService(new RoomService(roomStore), rateLimits, sequences, publisher);
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(new RoomMessageController(messages))
            .addFilters(new AuthRequestFilter(() -> sessions, "__Host-lf_session")).build();

    @Test
    void authenticatesAndValidatesBeforeCreatingMessage() throws Exception {
        UUID roomId = UUID.randomUUID();
        String path = "/api/v1/rooms/" + roomId + "/messages";
        assertEquals(401, mvc.perform(post(path).servletPath(path).contentType("application/json")
                .content("{\"content\":\"hello\"}")).andReturn().getResponse().getStatus());
        SessionService.IssuedSession issued = sessions.issue(42);
        Cookie cookie = new Cookie("__Host-lf_session", issued.credential().value());
        assertEquals(403, mvc.perform(post(path).servletPath(path).cookie(cookie)
                .header("X-Session-Id", issued.session().sessionId().toString())
                .contentType("application/json").content("{\"content\":\"hello\"}"))
                .andReturn().getResponse().getStatus());
        assertEquals(404, send(path, issued, cookie, "hello").getStatus());
        roomStore.current = new Room(1, roomId, 42, "房间", Instant.parse("2026-01-01T00:00:00Z"));
        MockHttpServletResponse response = send(path, issued, cookie, "hello");
        assertEquals(202, response.getStatus());
        assertEquals("no-store", response.getHeader("Cache-Control"));
        assertTrue(response.getContentAsString().contains("\"status\":\"accepted\""));
        assertTrue(response.getContentAsString().contains("\"messageId\":"));
        assertTrue(response.getContentAsString().contains("\"roomSeq\":\"1\""));
        assertEquals(429, send(path, issued, cookie, "hello").getStatus());
        assertEquals(1L, sequences.values.get(roomId));
        assertEquals(400, send(path, issued, cookie, " ").getStatus());
        assertEquals(400, send(path, issued, cookie, "x".repeat(101)).getStatus());
        rateLimits.users.clear();
        assertEquals(202, send(path, issued, cookie, "😀".repeat(100)).getStatus());
        String invalidPath = "/api/v1/rooms/not-a-uuid/messages";
        assertEquals(400, send(invalidPath, issued, cookie, "hello").getStatus());
        rateLimits.users.clear();
        Instant beforeSubmit = Instant.now();
        RoomMessage message = messages.submit(roomId, issued.session().userId(), "  hello  ").join();
        Instant afterSubmit = Instant.now();
        assertEquals(42, message.senderId());
        assertEquals("hello", message.content());
        assertNotNull(message.createdAt());
        assertFalse(message.createdAt().isBefore(beforeSubmit));
        assertFalse(message.createdAt().isAfter(afterSubmit));
        assertEquals(3, message.roomSeq());
        rateLimits.users.clear();
        assertNotEquals(message.messageId(), messages.submit(roomId, 42, "hello").join().messageId());
    }

    @Test
    void cooldownIsAccountWideAndStorageFailureIsUnavailable() throws Exception {
        UUID firstRoom = UUID.randomUUID();
        UUID secondRoom = UUID.randomUUID();
        SessionService.IssuedSession issued = sessions.issue(42);
        Cookie cookie = new Cookie("__Host-lf_session", issued.credential().value());
        roomStore.current = new Room(1, firstRoom, 42, "房间", Instant.parse("2026-01-01T00:00:00Z"));
        String firstPath = "/api/v1/rooms/" + firstRoom + "/messages";
        assertEquals(400, send(firstPath, issued, cookie, " ").getStatus());
        assertTrue(rateLimits.users.isEmpty());
        assertEquals(202, send(firstPath, issued, cookie, "hello").getStatus());
        roomStore.current = new Room(2, secondRoom, 42, "房间", Instant.parse("2026-01-01T00:00:00Z"));
        String secondPath = "/api/v1/rooms/" + secondRoom + "/messages";
        assertEquals(429, send(secondPath, issued, cookie, "hello").getStatus());
        rateLimits.unavailable = true;
        assertEquals(503, send(secondPath, issued, cookie, "hello").getStatus());
    }

    @Test
    void sequenceFailureReturnsUnavailableAndKeepsCooldown() throws Exception {
        UUID roomId = UUID.randomUUID();
        roomStore.current = new Room(1, roomId, 42, "房间", Instant.parse("2026-01-01T00:00:00Z"));
        SessionService.IssuedSession issued = sessions.issue(42);
        Cookie cookie = new Cookie("__Host-lf_session", issued.credential().value());
        String path = "/api/v1/rooms/" + roomId + "/messages";
        sequences.unavailable = true;
        assertEquals(503, send(path, issued, cookie, "hello").getStatus());
        sequences.unavailable = false;
        assertEquals(429, send(path, issued, cookie, "hello").getStatus());
        assertTrue(sequences.values.isEmpty());
    }

    @Test
    void waitsForBrokerConfirmationAndDistinguishesFailures() throws Exception {
        UUID roomId = UUID.randomUUID();
        roomStore.current = new Room(1, roomId, 42, "房间", Instant.parse("2026-01-01T00:00:00Z"));
        SessionService.IssuedSession issued = sessions.issue(42);
        Cookie cookie = new Cookie("__Host-lf_session", issued.credential().value());
        String path = "/api/v1/rooms/" + roomId + "/messages";
        publisher.confirmation = new CompletableFuture<>();
        MvcResult pending = mvc.perform(post(path).servletPath(path).cookie(cookie)
                .header("X-Session-Id", issued.session().sessionId().toString())
                .header("X-CSRF-TOKEN", issued.session().csrfToken()).contentType("application/json")
                .content("{\"content\":\"hello\"}")).andReturn();
        assertTrue(pending.getRequest().isAsyncStarted());
        assertFalse(publisher.confirmation.isDone());
        publisher.confirmation.complete(null);
        assertEquals(202, mvc.perform(asyncDispatch(pending)).andReturn().getResponse().getStatus());

        rateLimits.users.clear();
        publisher.confirmation = CompletableFuture.failedFuture(new RoomMessagePublishException(
                RoomMessagePublishException.Code.NOT_SENT, "未发出", null));
        MockHttpServletResponse notSent = send(path, issued, cookie, "hello");
        assertEquals(503, notSent.getStatus());
        assertTrue(notSent.getContentAsString().contains("ROOM_MESSAGE_NOT_SENT"));
        rateLimits.users.clear();
        publisher.confirmation = CompletableFuture.failedFuture(new RoomMessagePublishException(
                RoomMessagePublishException.Code.UNKNOWN, "未知", null));
        MockHttpServletResponse unknown = send(path, issued, cookie, "hello");
        assertEquals(503, unknown.getStatus());
        assertTrue(unknown.getContentAsString().contains("ROOM_MESSAGE_SUBMISSION_UNKNOWN"));
    }

    @Test
    void httpTimeoutDoesNotCancelPendingPublish() throws Exception {
        UUID roomId = UUID.randomUUID();
        roomStore.current = new Room(1, roomId, 42, "房间", Instant.parse("2026-01-01T00:00:00Z"));
        SessionService.IssuedSession issued = sessions.issue(42);
        Cookie cookie = new Cookie("__Host-lf_session", issued.credential().value());
        String path = "/api/v1/rooms/" + roomId + "/messages";
        publisher.confirmation = new CompletableFuture<>();
        MvcResult pending = mvc.perform(post(path).servletPath(path).cookie(cookie)
                .header("X-Session-Id", issued.session().sessionId().toString())
                .header("X-CSRF-TOKEN", issued.session().csrfToken()).contentType("application/json")
                .content("{\"content\":\"hello\"}")).andReturn();
        pending.getAsyncResult(5000);
        MockHttpServletResponse response = mvc.perform(asyncDispatch(pending)).andReturn().getResponse();
        assertEquals(503, response.getStatus());
        assertTrue(response.getContentAsString().contains("ROOM_MESSAGE_SUBMISSION_UNKNOWN"));
        assertFalse(publisher.confirmation.isDone());
        assertTrue(publisher.confirmation.complete(null));
    }

    private MockHttpServletResponse send(String path, SessionService.IssuedSession issued, Cookie cookie,
            String content) throws Exception {
        MvcResult result = mvc.perform(post(path).servletPath(path).cookie(cookie)
                .header("X-Session-Id", issued.session().sessionId().toString())
                .header("X-CSRF-TOKEN", issued.session().csrfToken()).contentType("application/json")
                .content("{\"content\":\"" + content + "\"}")).andReturn();
        if (result.getRequest().isAsyncStarted()) {
            return mvc.perform(asyncDispatch(result)).andReturn().getResponse();
        }
        return result.getResponse();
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
        @Override public Room create(UUID id, long ownerId, String title) { throw new UnsupportedOperationException(); }
        @Override public Room findByRoomId(UUID id) {
            return current != null && current.roomId().equals(id) ? current : null;
        }
    }

    private static final class MemoryRateLimits implements RoomMessageRateLimitRepository {
        private final Set<Long> users = new HashSet<>();
        private boolean unavailable;
        @Override public boolean tryAcquire(long userId, Duration cooldown) {
            assertEquals(Duration.ofSeconds(10), cooldown);
            if (unavailable) throw new RoomMessageRateLimitStorageException("unavailable");
            return users.add(userId);
        }
    }

    private static final class MemorySequences implements RoomMessageSequenceRepository {
        private final Map<UUID, Long> values = new HashMap<>();
        private boolean unavailable;
        @Override public long nextSequence(UUID roomId) {
            if (unavailable) throw new RoomMessageSequenceStorageException("unavailable");
            return values.merge(roomId, 1L, Long::sum);
        }
    }

    private static final class FakePublisher implements RoomMessagePublisher {
        private CompletableFuture<Void> confirmation = CompletableFuture.completedFuture(null);
        @Override public CompletableFuture<Void> publish(RoomMessage roomMessage) { return confirmation; }
    }
}
