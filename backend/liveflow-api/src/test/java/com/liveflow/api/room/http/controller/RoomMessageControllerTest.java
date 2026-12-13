package com.liveflow.api.room.http.controller;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.liveflow.api.auth.filter.AuthRequestFilter;
import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.persistence.SessionRepository;
import com.liveflow.core.auth.session.service.SessionService;
import com.liveflow.core.room.message.exception.RoomMessagePublishException;
import com.liveflow.core.room.message.exception.RoomMessageRateLimitStorageException;
import com.liveflow.core.room.message.exception.RoomMessageSequenceStorageException;
import com.liveflow.core.room.message.model.RoomMessage;
import com.liveflow.core.room.message.producer.RoomMessageProducer;
import com.liveflow.core.room.message.ratelimit.RoomMessageRateLimiter;
import com.liveflow.core.room.message.sequence.RoomSequenceGenerator;
import com.liveflow.core.room.message.service.RoomMessageService;
import com.liveflow.core.room.model.Room;
import com.liveflow.core.room.persistence.RoomRepository;
import com.liveflow.core.room.service.RoomService;
import jakarta.servlet.http.Cookie;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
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
    /** 供测试读写和核对的会话或业务状态。 */
    private final MemorySessions memorySessions = new MemorySessions();
    /** 供测试读写和核对的会话或业务状态。 */
    private final SessionService sessionService = new SessionService(memorySessions);
    /** 测试房间的本地存储。 */
    private final MemoryRooms memoryRooms = new MemoryRooms();
    /** 控制测试中的额度申请结果。 */
    private final MemoryRateLimits memoryRateLimits = new MemoryRateLimits();
    /** 模拟各房间序号分配。 */
    private final MemorySequences memorySequences = new MemorySequences();
    /** 供断言观察的发布端。 */
    private final FakePublisher fakePublisher = new FakePublisher();
    /** 用于核对消息处理结果的测试对象。 */
    private final RoomMessageService roomMessageService = new RoomMessageService(new RoomService(memoryRooms), memoryRateLimits, memorySequences, fakePublisher);
    /** 模拟 HTTP 请求并断言状态码和响应体。 */
    private final MockMvc mockMvc = MockMvcBuilders.standaloneSetup(new RoomMessageController(roomMessageService))
            .addFilters(new AuthRequestFilter(() -> sessionService, "__Host-lf_session")).build();

    /** 身份与内容检查通过后才能创建弹幕。 */
    @Test
    void authenticatesAndValidatesBeforeCreatingMessage() throws Exception {
        UUID roomId = UUID.randomUUID();
        String path = "/api/v1/rooms/" + roomId + "/messages";
        assertEquals(401, mockMvc.perform(post(path).servletPath(path).contentType("application/json")
                .content("{\"content\":\"hello\"}")).andReturn().getResponse().getStatus());
        SessionService.IssuedSession issued = sessionService.issue(42);
        Cookie cookie = new Cookie("__Host-lf_session", issued.credential().value());
        assertEquals(403, mockMvc.perform(post(path).servletPath(path).cookie(cookie)
                .header("X-Session-Id", issued.session().sessionId().toString())
                .contentType("application/json").content("{\"content\":\"hello\"}"))
                .andReturn().getResponse().getStatus());
        assertEquals(404, send(path, issued, cookie, "hello").getStatus());
        memoryRooms.current = new Room(1, roomId, 42, "房间", Instant.parse("2026-01-01T00:00:00Z"));
        MockHttpServletResponse response = send(path, issued, cookie, "hello");
        assertEquals(202, response.getStatus());
        assertEquals("no-store", response.getHeader("Cache-Control"));
        assertTrue(response.getContentAsString().contains("\"status\":\"accepted\""));
        assertTrue(response.getContentAsString().contains("\"messageId\":"));
        assertTrue(response.getContentAsString().contains("\"roomSeq\":\"1\""));
        assertEquals(429, send(path, issued, cookie, "hello").getStatus());
        assertEquals(1L, memorySequences.values.get(roomId));
        assertEquals(400, send(path, issued, cookie, " ").getStatus());
        assertEquals(400, send(path, issued, cookie, "x".repeat(101)).getStatus());
        memoryRateLimits.users.clear();
        assertEquals(202, send(path, issued, cookie, "😀".repeat(100)).getStatus());
        String invalidPath = "/api/v1/rooms/not-a-uuid/messages";
        assertEquals(400, send(invalidPath, issued, cookie, "hello").getStatus());
        memoryRateLimits.users.clear();
        Instant beforeSubmit = Instant.now();
        RoomMessage message = roomMessageService.submit(roomId, issued.session().userId(), "  hello  ").join();
        Instant afterSubmit = Instant.now();
        assertEquals(42, message.senderId());
        assertEquals("hello", message.content());
        assertNotNull(message.createdAt());
        assertFalse(message.createdAt().isBefore(beforeSubmit));
        assertFalse(message.createdAt().isAfter(afterSubmit));
        assertEquals(3, message.roomSeq());
        memoryRateLimits.users.clear();
        assertNotEquals(message.messageId(), roomMessageService.submit(roomId, 42, "hello").join().messageId());
    }

    /** 切换房间不能绕过账号冷却，限流存储异常时拒绝发送。 */
    @Test
    void cooldownIsAccountWideAndStorageFailureIsUnavailable() throws Exception {
        UUID firstRoom = UUID.randomUUID();
        UUID secondRoom = UUID.randomUUID();
        SessionService.IssuedSession issued = sessionService.issue(42);
        Cookie cookie = new Cookie("__Host-lf_session", issued.credential().value());
        memoryRooms.current = new Room(1, firstRoom, 42, "房间", Instant.parse("2026-01-01T00:00:00Z"));
        String firstPath = "/api/v1/rooms/" + firstRoom + "/messages";
        assertEquals(400, send(firstPath, issued, cookie, " ").getStatus());
        assertTrue(memoryRateLimits.users.isEmpty());
        assertEquals(202, send(firstPath, issued, cookie, "hello").getStatus());
        memoryRooms.current = new Room(2, secondRoom, 42, "房间", Instant.parse("2026-01-01T00:00:00Z"));
        String secondPath = "/api/v1/rooms/" + secondRoom + "/messages";
        assertEquals(429, send(secondPath, issued, cookie, "hello").getStatus());
        memoryRateLimits.unavailable = true;
        assertEquals(503, send(secondPath, issued, cookie, "hello").getStatus());
    }

    /** 分配序号失败时返回不可用，已占用的冷却不回滚。 */
    @Test
    void sequenceFailureReturnsUnavailableAndKeepsCooldown() throws Exception {
        UUID roomId = UUID.randomUUID();
        memoryRooms.current = new Room(1, roomId, 42, "房间", Instant.parse("2026-01-01T00:00:00Z"));
        SessionService.IssuedSession issued = sessionService.issue(42);
        Cookie cookie = new Cookie("__Host-lf_session", issued.credential().value());
        String path = "/api/v1/rooms/" + roomId + "/messages";
        memorySequences.unavailable = true;
        assertEquals(503, send(path, issued, cookie, "hello").getStatus());
        memorySequences.unavailable = false;
        assertEquals(429, send(path, issued, cookie, "hello").getStatus());
        assertTrue(memorySequences.values.isEmpty());
    }

    /** 检查响应等待 Kafka 确认，并区分未发送与结果未知。 */
    @Test
    void waitsForBrokerConfirmationAndDistinguishesFailures() throws Exception {
        UUID roomId = UUID.randomUUID();
        memoryRooms.current = new Room(1, roomId, 42, "房间", Instant.parse("2026-01-01T00:00:00Z"));
        SessionService.IssuedSession issued = sessionService.issue(42);
        Cookie cookie = new Cookie("__Host-lf_session", issued.credential().value());
        String path = "/api/v1/rooms/" + roomId + "/messages";
        fakePublisher.confirmation = new CompletableFuture<>();
        MvcResult pending = mockMvc.perform(post(path).servletPath(path).cookie(cookie)
                .header("X-Session-Id", issued.session().sessionId().toString())
                .header("X-CSRF-TOKEN", issued.session().csrfToken()).contentType("application/json")
                .content("{\"content\":\"hello\"}")).andReturn();
        assertTrue(pending.getRequest().isAsyncStarted());
        assertFalse(fakePublisher.confirmation.isDone());
        fakePublisher.confirmation.complete(null);
        assertEquals(202, mockMvc.perform(asyncDispatch(pending)).andReturn().getResponse().getStatus());

        memoryRateLimits.users.clear();
        fakePublisher.confirmation = CompletableFuture.failedFuture(new RoomMessagePublishException(
                RoomMessagePublishException.Code.NOT_SENT, "未发出", null));
        MockHttpServletResponse notSent = send(path, issued, cookie, "hello");
        assertEquals(503, notSent.getStatus());
        assertTrue(notSent.getContentAsString().contains("ROOM_MESSAGE_NOT_SENT"));
        memoryRateLimits.users.clear();
        fakePublisher.confirmation = CompletableFuture.failedFuture(new RoomMessagePublishException(
                RoomMessagePublishException.Code.UNKNOWN, "未知", null));
        MockHttpServletResponse unknown = send(path, issued, cookie, "hello");
        assertEquals(503, unknown.getStatus());
        assertTrue(unknown.getContentAsString().contains("ROOM_MESSAGE_SUBMISSION_UNKNOWN"));
    }

    /** HTTP 等待超时不能取消仍在途的发布。 */
    @Test
    void httpTimeoutDoesNotCancelPendingPublish() throws Exception {
        UUID roomId = UUID.randomUUID();
        memoryRooms.current = new Room(1, roomId, 42, "房间", Instant.parse("2026-01-01T00:00:00Z"));
        SessionService.IssuedSession issued = sessionService.issue(42);
        Cookie cookie = new Cookie("__Host-lf_session", issued.credential().value());
        String path = "/api/v1/rooms/" + roomId + "/messages";
        fakePublisher.confirmation = new CompletableFuture<>();
        MvcResult pending = mockMvc.perform(post(path).servletPath(path).cookie(cookie)
                .header("X-Session-Id", issued.session().sessionId().toString())
                .header("X-CSRF-TOKEN", issued.session().csrfToken()).contentType("application/json")
                .content("{\"content\":\"hello\"}")).andReturn();
        pending.getAsyncResult(5000);
        MockHttpServletResponse response = mockMvc.perform(asyncDispatch(pending)).andReturn().getResponse();
        assertEquals(503, response.getStatus());
        assertTrue(response.getContentAsString().contains("ROOM_MESSAGE_SUBMISSION_UNKNOWN"));
        assertFalse(fakePublisher.confirmation.isDone());
        assertTrue(fakePublisher.confirmation.complete(null));
    }

    /** 触发测试消息发送，供后续断言检查实际结果。 */
    private MockHttpServletResponse send(String path, SessionService.IssuedSession issued, Cookie cookie,
            String content) throws Exception {
        MvcResult result = mockMvc.perform(post(path).servletPath(path).cookie(cookie)
                .header("X-Session-Id", issued.session().sessionId().toString())
                .header("X-CSRF-TOKEN", issued.session().csrfToken()).contentType("application/json")
                .content("{\"content\":\"" + content + "\"}")).andReturn();
        if (result.getRequest().isAsyncStarted()) {
            return mockMvc.perform(asyncDispatch(result)).andReturn().getResponse();
        }
        return result.getResponse();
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
        /** 当前场景不应进入该分支，意外调用时立即使测试失败。 */
        @Override public Room create(UUID id, long ownerId, String title) { throw new UnsupportedOperationException(); }
        /** 按对外标识查询测试房间，未找到返回 null。 */
        @Override public Room findByRoomId(UUID id) {
            return current != null && current.roomId().equals(id) ? current : null;
        }
    }

    /** 模拟账号冷却和限流存储不可用。 */
    private static final class MemoryRateLimits implements RoomMessageRateLimiter {
        /** 记录已经占用发送额度的账号。 */
        private final Set<Long> users = new HashSet<>();
        /** 启用后模拟底层操作失败。 */
        private boolean unavailable;
        /** 模拟额度占用或故障，让测试控制后续流程是否执行。 */
        @Override public boolean tryAcquire(long userId, Duration cooldown) {
            assertEquals(Duration.ofSeconds(10), cooldown);
            if (unavailable) throw new RoomMessageRateLimitStorageException("unavailable");
            return users.add(userId);
        }
    }

    /** 按房间分配测试序号，也能模拟分配失败。 */
    private static final class MemorySequences implements RoomSequenceGenerator {
        /** 保存各房间最近一次分配的序号。 */
        private final Map<UUID, Long> values = new HashMap<>();
        /** 启用后模拟底层操作失败。 */
        private boolean unavailable;
        /** 为指定房间产生下一条测试序号。 */
        @Override public long nextSequence(UUID roomId) {
            if (unavailable) throw new RoomMessageSequenceStorageException("unavailable");
            return values.merge(roomId, 1L, Long::sum);
        }
    }

    /** 手动完成发布确认，区分请求超时和发送结果。 */
    private static final class FakePublisher implements RoomMessageProducer {
        /** 手动控制异步发布完成时机。 */
        private CompletableFuture<Void> confirmation = CompletableFuture.completedFuture(null);
        /** 记录发布内容并按测试预设交付结果。 */
        @Override public CompletableFuture<Void> publish(RoomMessage roomMessage) { return confirmation; }
    }
}
