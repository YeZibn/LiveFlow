package com.liveflow.api.room.websocket;

import static org.junit.jupiter.api.Assertions.*;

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
class RoomConnectionsTest {
    @Test
    void dispatchesOnlyToReadyConnectionsInTargetRoom() throws Exception {
        RoomConnections rooms = new RoomConnections();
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
            assertTrue(connection.tryCompleteAuthentication());
        }
        assertTrue(ready.joinIfAuthenticated(firstRoom, () -> rooms.join(firstRoom, ready)));
        assertTrue(notReady.joinIfAuthenticated(firstRoom, () -> rooms.join(firstRoom, notReady)));
        assertTrue(otherRoom.joinIfAuthenticated(secondRoom, () -> rooms.join(secondRoom, otherRoom)));
        assertTrue(ready.markReady());
        assertTrue(otherRoom.markReady());
        rooms.offerToRoom(firstRoom, "{\"content\":\"message\"}");
        assertEquals("message", JsonMapper.builder().build().readTree(sent.poll(2, TimeUnit.SECONDS)).get("messages").get(0).get("content").asString());
        assertTrue(notReady.messageSnapshot().isEmpty());
        assertTrue(otherRoom.messageSnapshot().isEmpty());
        ready.markClosed();
        rooms.offerToRoom(firstRoom, "late");
        assertTrue(ready.messageSnapshot().isEmpty());
        otherRoom.markClosed();
        notReady.markClosed();
    }

    @Test
    void groupsConnectionsAndRemovesOnlyTheClosedConnection() {
        RoomConnections rooms = new RoomConnections();
        UUID firstRoom = UUID.randomUUID();
        UUID secondRoom = UUID.randomUUID();
        WebSocketSession first = socket("first");
        WebSocketSession second = socket("second");
        WebSocketSession third = socket("third");
        rooms.join(firstRoom, connection(first));
        WebSocketConnection secondConnection = connection(second);
        rooms.join(firstRoom, secondConnection);
        WebSocketConnection thirdConnection = connection(third);
        rooms.join(secondRoom, thirdConnection);
        assertEquals(2, rooms.snapshot(firstRoom).size());
        assertEquals(1, rooms.snapshot(secondRoom).size());
        assertThrows(UnsupportedOperationException.class, () -> rooms.snapshot(firstRoom).clear());
        rooms.leave(firstRoom, "first");
        rooms.leave(firstRoom, "first");
        assertEquals(secondConnection, rooms.snapshot(firstRoom).getFirst());
        rooms.leave(firstRoom, "second");
        assertTrue(rooms.snapshot(firstRoom).isEmpty());
        assertEquals(thirdConnection, rooms.snapshot(secondRoom).getFirst());
    }

    @Test
    void concurrentLastLeaveAndNewJoinNeverLoseNewConnection() throws Exception {
        RoomConnections rooms = new RoomConnections();
        UUID room = UUID.randomUUID();
        WebSocketSession oldSocket = socket("old");
        WebSocketSession newSocket = socket("new");
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 500; i++) {
                rooms.join(room, connection(oldSocket));
                CountDownLatch start = new CountDownLatch(1);
                Future<?> leaving = executor.submit(() -> { await(start); rooms.leave(room, "old"); });
                Future<?> joining = executor.submit(() -> { await(start); rooms.join(room, connection(newSocket)); });
                start.countDown();
                leaving.get(2, TimeUnit.SECONDS);
                joining.get(2, TimeUnit.SECONDS);
                assertEquals(1, rooms.snapshot(room).size());
                assertEquals("new", rooms.snapshot(room).getFirst().connectionId());
                rooms.leave(room, "new");
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void concurrentRegistrationAndCloseDoNotLeaveClosedConnection() throws Exception {
        RoomConnections rooms = new RoomConnections();
        UUID room = UUID.randomUUID();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 500; i++) {
                WebSocketSession socket = socket("connection-" + i);
                WebSocketConnection pending = new WebSocketConnection(socket, Duration.ofSeconds(10), 100, JsonMapper.builder().build(), 30, Duration.ofMillis(30), ignored -> {}, ignored -> {});
                assertTrue(pending.tryBeginAuthentication());
                assertTrue(pending.tryCompleteAuthentication());
                CountDownLatch start = new CountDownLatch(1);
                Future<?> join = executor.submit(() -> {
                    await(start);
                    pending.joinIfAuthenticated(room, () -> rooms.join(room, pending));
                });
                Future<?> close = executor.submit(() -> {
                    await(start);
                    pending.markClosed();
                    UUID joinedRoom = pending.roomId();
                    if (joinedRoom != null) rooms.leave(joinedRoom, socket.getId());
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
        return new WebSocketConnection(socket, Duration.ofSeconds(10), 100, JsonMapper.builder().build(), 30, Duration.ofMillis(30), ignored -> {}, ignored -> {});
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
