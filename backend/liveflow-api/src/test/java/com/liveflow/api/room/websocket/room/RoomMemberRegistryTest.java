package com.liveflow.api.room.websocket.room;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.api.room.websocket.connection.RecordingConnectionListener;
import com.liveflow.api.room.websocket.connection.WebSocketConnection;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.web.socket.WebSocketSession;
import tools.jackson.databind.json.JsonMapper;

/** 验证本机房间集合的并发登记与关闭清理。 */
class RoomMemberRegistryTest {
    @Test
    void dispatchesOnlyToReadyConnectionsInTargetRoom() throws Exception {
        RoomMemberRegistry rooms = new RoomMemberRegistry();
        UUID firstRoom = UUID.randomUUID();
        UUID secondRoom = UUID.randomUUID();
        java.util.concurrent.BlockingQueue<String> sent = new java.util.concurrent.LinkedBlockingQueue<>();
        WebSocketSession readySocket = (WebSocketSession) Proxy.newProxyInstance(WebSocketSession.class.getClassLoader(),
                new Class<?>[] {WebSocketSession.class}, (proxy, method, args) -> {
                    if (method.getName().equals("getId")) return "ready";
                    if (method.getName().equals("isOpen")) return true;
                    if (method.getName().equals("sendMessage")) { sent.add(((org.springframework.web.socket.TextMessage) args[0]).getPayload()); return null; }
                    return null;
                });
        WebSocketConnection ready = connection(readySocket);
        WebSocketConnection notReady = connection(socket("not-ready"));
        WebSocketConnection otherRoom = connection(socket("other"));
        for (WebSocketConnection connection : java.util.List.of(ready, notReady, otherRoom)) {
            assertTrue(connection.tryBeginAuthentication());
            UUID target = connection == otherRoom ? secondRoom : firstRoom;
            assertTrue(connection.tryCompleteAuthentication(new RoomTicketBinding(1L, UUID.randomUUID(), target)));
        }
        assertTrue(ready.joinIfAuthenticated(firstRoom, () -> rooms.add(firstRoom, ready)));
        assertTrue(notReady.joinIfAuthenticated(firstRoom, () -> rooms.add(firstRoom, notReady)));
        assertTrue(otherRoom.joinIfAuthenticated(secondRoom, () -> rooms.add(secondRoom, otherRoom)));
        assertTrue(ready.markReady());
        assertTrue(otherRoom.markReady());
        rooms.broadcast(firstRoom, "{\"content\":\"message\"}");
        assertEquals("message", JsonMapper.builder().build().readTree(sent.poll(2, TimeUnit.SECONDS)).get("messages").get(0).get("content").asString());
        assertTrue(notReady.messageSnapshot().isEmpty());
        assertTrue(otherRoom.messageSnapshot().isEmpty());
        ready.markClosed();
        rooms.broadcast(firstRoom, "late");
        assertTrue(ready.messageSnapshot().isEmpty());
        otherRoom.markClosed();
        notReady.markClosed();
    }

    @Test
    void groupsConnectionsAndRemovesOnlyTheClosedConnection() {
        RoomMemberRegistry rooms = new RoomMemberRegistry();
        UUID firstRoom = UUID.randomUUID();
        UUID secondRoom = UUID.randomUUID();
        WebSocketSession first = socket("first");
        WebSocketSession second = socket("second");
        WebSocketSession third = socket("third");
        rooms.add(firstRoom, connection(first));
        WebSocketConnection secondConnection = connection(second);
        rooms.add(firstRoom, secondConnection);
        WebSocketConnection thirdConnection = connection(third);
        rooms.add(secondRoom, thirdConnection);
        assertEquals(2, rooms.getConnectionCount(firstRoom));
        assertEquals(1, rooms.snapshot(secondRoom).size());
        assertThrows(UnsupportedOperationException.class, () -> rooms.snapshot(firstRoom).clear());
        rooms.remove(firstRoom, "first");
        rooms.remove(firstRoom, "first");
        assertEquals(secondConnection, rooms.snapshot(firstRoom).getFirst());
        rooms.remove(firstRoom, "second");
        assertTrue(rooms.isEmpty(firstRoom));
        assertEquals(thirdConnection, rooms.snapshot(secondRoom).getFirst());
    }

    @Test
    void concurrentLastLeaveAndNewJoinNeverLoseNewConnection() throws Exception {
        RoomMemberRegistry rooms = new RoomMemberRegistry();
        UUID room = UUID.randomUUID();
        WebSocketSession oldSocket = socket("old");
        WebSocketSession newSocket = socket("new");
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 500; i++) {
                rooms.add(room, connection(oldSocket));
                CountDownLatch start = new CountDownLatch(1);
                Future<?> leaving = executor.submit(() -> { await(start); rooms.remove(room, "old"); });
                Future<?> joining = executor.submit(() -> { await(start); rooms.add(room, connection(newSocket)); });
                start.countDown();
                leaving.get(2, TimeUnit.SECONDS);
                joining.get(2, TimeUnit.SECONDS);
                assertEquals(1, rooms.snapshot(room).size());
                assertEquals("new", rooms.snapshot(room).getFirst().connectionId());
                rooms.remove(room, "new");
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void concurrentRegistrationAndCloseDoNotLeaveClosedConnection() throws Exception {
        RoomMemberRegistry rooms = new RoomMemberRegistry();
        UUID room = UUID.randomUUID();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 500; i++) {
                WebSocketSession socket = socket("connection-" + i);
                WebSocketConnection pending = new WebSocketConnection(socket, Duration.ofSeconds(10), 100, JsonMapper.builder().build(), 30, Duration.ofMillis(30), new RecordingConnectionListener());
                assertTrue(pending.tryBeginAuthentication());
                assertTrue(pending.tryCompleteAuthentication(new RoomTicketBinding(1L, UUID.randomUUID(), room)));
                CountDownLatch start = new CountDownLatch(1);
                Future<?> join = executor.submit(() -> {
                    await(start);
                    pending.joinIfAuthenticated(room, () -> rooms.add(room, pending));
                });
                Future<?> close = executor.submit(() -> {
                    await(start);
                    pending.markClosed();
                    UUID joinedRoom = pending.joinedRoomId();
                    if (joinedRoom != null) rooms.remove(joinedRoom, socket.getId());
                });
                start.countDown();
                join.get(2, TimeUnit.SECONDS);
                close.get(2, TimeUnit.SECONDS);
                assertTrue(rooms.snapshot(room).isEmpty());
            }
        } finally {
            executor.shutdownNow();
        }
    }

    private static WebSocketConnection connection(WebSocketSession socket) {
        return new WebSocketConnection(socket, Duration.ofSeconds(10), 100, JsonMapper.builder().build(), 30, Duration.ofMillis(30), new RecordingConnectionListener());
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
    }

    private static WebSocketSession socket(String id) {
        return (WebSocketSession) Proxy.newProxyInstance(WebSocketSession.class.getClassLoader(),
                new Class<?>[] {WebSocketSession.class}, (proxy, method, args) -> {
                    if (method.getName().equals("getId")) return id;
                    if (method.getName().equals("equals")) return proxy == args[0];
                    if (method.getName().equals("hashCode")) return System.identityHashCode(proxy);
                    return null;
                });
    }
}
