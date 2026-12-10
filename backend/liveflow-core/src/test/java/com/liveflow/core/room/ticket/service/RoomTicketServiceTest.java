package com.liveflow.core.room.ticket.service;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.auth.session.exception.SessionFailure;
import com.liveflow.core.auth.session.exception.SessionStorageException;
import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.persistence.SessionRepository;
import com.liveflow.core.auth.session.service.SessionService;
import com.liveflow.core.room.exception.RoomFailure;
import com.liveflow.core.room.model.Room;
import com.liveflow.core.room.persistence.RoomRepository;
import com.liveflow.core.room.service.RoomService;
import com.liveflow.core.room.ticket.exception.RoomTicketFailure;
import com.liveflow.core.room.ticket.exception.RoomTicketStorageException;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import com.liveflow.core.room.ticket.persistence.RoomTicketRepository;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** 验证 Ticket 签发、原子消费的编排，以及兑换时 Session 和房间复查。 */
class RoomTicketServiceTest {
    private static final Instant NOW = Instant.parse("2026-12-10T00:00:00Z");
    private final MemorySessions sessionStore = new MemorySessions();
    private final SessionService sessions = new SessionService(sessionStore, Clock.fixed(NOW, ZoneOffset.UTC));
    private final MemoryRooms roomStore = new MemoryRooms();
    private final RoomService rooms = new RoomService(roomStore);
    private final MemoryTickets tickets = new MemoryTickets();
    private final RoomTicketService service = new RoomTicketService(tickets, rooms, sessions);
    private final UUID roomId = UUID.randomUUID();

    @Test
    void issuesHashedBoundTicketAndRedeemsOnlyOnce() throws Exception {
        LoginSession session = sessions.issue(42).session();
        RoomTicketService.IssuedTicket issued = service.issue(session, roomId);
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(issued.ticket().getBytes(StandardCharsets.US_ASCII)));
        assertEquals(43, issued.ticket().length());
        assertEquals(30, issued.expiresInSeconds());
        assertEquals(Duration.ofSeconds(30), tickets.ttl);
        assertEquals(new RoomTicketBinding(42, session.sessionId(), roomId), tickets.records.get(hash));
        assertFalse(tickets.records.containsKey(issued.ticket()));
        assertFalse(issued.toString().contains(issued.ticket()));
        assertEquals(tickets.records.get(hash), service.redeem(issued.ticket()));
        assertEquals(RoomTicketFailure.Code.TICKET_INVALID,
                assertThrows(RoomTicketFailure.class, () -> service.redeem(issued.ticket())).code());
    }

    @Test
    void invalidFormatDoesNotTouchStoreAndMissingRoomBlocksIssue() {
        assertEquals(RoomTicketFailure.Code.TICKET_INVALID,
                assertThrows(RoomTicketFailure.class, () -> service.redeem("bad")).code());
        assertEquals(0, tickets.consumes);
        roomStore.exists = false;
        LoginSession session = sessions.issue(42).session();
        assertEquals(RoomTicketFailure.Code.ROOM_NOT_FOUND,
                assertThrows(RoomTicketFailure.class, () -> service.issue(session, roomId)).code());
        assertEquals(0, tickets.saves);
    }

    @Test
    void replacedOrExpiredSessionsRejectAfterTicketConsumption() {
        LoginSession old = sessions.issue(42).session();
        RoomTicketService.IssuedTicket issued = service.issue(old, roomId);
        sessions.issue(42);
        assertEquals(SessionFailure.Code.AUTH_SESSION_INACTIVE,
                assertThrows(SessionFailure.class, () -> service.redeem(issued.ticket())).code());
        assertEquals(RoomTicketFailure.Code.TICKET_INVALID,
                assertThrows(RoomTicketFailure.class, () -> service.redeem(issued.ticket())).code());

        LoginSession current = sessionStore.current;
        RoomTicketService.IssuedTicket expires = service.issue(current, roomId);
        SessionService expired = new SessionService(sessionStore, Clock.fixed(current.expiresAt(), ZoneOffset.UTC));
        RoomTicketService expiredService = new RoomTicketService(tickets, rooms, expired);
        assertEquals(SessionFailure.Code.AUTH_SESSION_INACTIVE,
                assertThrows(SessionFailure.class, () -> expiredService.redeem(expires.ticket())).code());
        assertEquals(RoomTicketFailure.Code.TICKET_INVALID,
                assertThrows(RoomTicketFailure.class, () -> expiredService.redeem(expires.ticket())).code());
    }

    @Test
    void missingRoomAndStorageFailuresRemainDistinct() {
        LoginSession session = sessions.issue(42).session();
        RoomTicketService.IssuedTicket issued = service.issue(session, roomId);
        roomStore.exists = false;
        assertEquals(RoomTicketFailure.Code.ROOM_NOT_FOUND,
                assertThrows(RoomTicketFailure.class, () -> service.redeem(issued.ticket())).code());
        assertEquals(RoomTicketFailure.Code.TICKET_INVALID,
                assertThrows(RoomTicketFailure.class, () -> service.redeem(issued.ticket())).code());
        roomStore.exists = true;
        tickets.fail = true;
        assertThrows(RoomTicketStorageException.class, () -> service.issue(session, roomId));
        tickets.fail = false;
        RoomTicketService.IssuedTicket another = service.issue(session, roomId);
        sessionStore.fail = true;
        assertEquals(SessionFailure.Code.AUTH_SERVICE_UNAVAILABLE,
                assertThrows(SessionFailure.class, () -> service.redeem(another.ticket())).code());
        sessionStore.fail = false;
        assertEquals(RoomTicketFailure.Code.TICKET_INVALID,
                assertThrows(RoomTicketFailure.class, () -> service.redeem(another.ticket())).code());
        roomStore.fail = true;
        assertEquals(RoomFailure.Code.STORAGE_UNAVAILABLE,
                assertThrows(RoomFailure.class, () -> service.issue(session, roomId)).code());
    }

    @Test
    void retriesOnlyConfirmedTicketCollisions() {
        LoginSession session = sessions.issue(42).session();
        tickets.collisions = 1;
        assertNotNull(service.issue(session, roomId));
        assertEquals(2, tickets.saves);
        tickets.collisions = 2;
        assertEquals(RoomTicketFailure.Code.TICKET_UNAVAILABLE,
                assertThrows(RoomTicketFailure.class, () -> service.issue(session, roomId)).code());
    }

    private static final class MemoryTickets implements RoomTicketRepository {
        private final Map<String, RoomTicketBinding> records = new HashMap<>();
        private Duration ttl;
        private int consumes;
        private int saves;
        private int collisions;
        private boolean fail;
        @Override public boolean save(String hash, RoomTicketBinding binding, Duration lifetime) {
            saves++;
            if (fail) throw new RoomTicketStorageException("unavailable");
            if (collisions > 0) { collisions--; return false; }
            ttl = lifetime;
            return records.putIfAbsent(hash, binding) == null;
        }
        @Override public RoomTicketBinding consume(String hash) {
            consumes++;
            if (fail) throw new RoomTicketStorageException("unavailable");
            return records.remove(hash);
        }
    }

    private static final class MemorySessions implements SessionRepository {
        private LoginSession current;
        private boolean fail;
        @Override public void replace(LoginSession session) { current = session; }
        @Override public java.util.Optional<LoginSession> findCurrent(long userId) {
            if (fail) throw new SessionStorageException("unavailable");
            return java.util.Optional.ofNullable(current).filter(session -> session.userId() == userId);
        }
        @Override public boolean revokeIfCurrent(long id, UUID sessionId, String hash) { return false; }
    }

    private static final class MemoryRooms implements RoomRepository {
        private boolean exists = true;
        private boolean fail;
        @Override public Room create(UUID id, long owner, String title) { throw new UnsupportedOperationException(); }
        @Override public Room findByRoomId(UUID id) {
            if (fail) throw new RoomFailure(RoomFailure.Code.STORAGE_UNAVAILABLE);
            return exists ? new Room(1, id, 42, "房间", NOW) : null;
        }
    }
}
