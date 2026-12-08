package com.liveflow.api.room.message;

import com.liveflow.core.auth.session.AuthSessionStore;
import com.liveflow.core.room.message.RoomEvents;
import com.liveflow.core.room.message.RoomMessageBroadcast;
import com.liveflow.core.room.message.RoomTicketService;
import com.liveflow.core.room.message.RoomTicketStore.Binding;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.PingMessage;
import org.springframework.web.socket.PongMessage;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RoomSocketHandlerTest {

    private final JsonMapper json = JsonMapper.builder().build();

    private RoomEvents.Message msg(int seq, String content) {
        return new RoomEvents.Message(Integer.toString(seq), UUID.randomUUID(),
                "观众", content, RoomEvents.UTC_MILLIS.format(Instant.now()));
    }

    @Test
    void dropsOldestMessagesOnOverflowWhileKeepingConnectionOpenAndFastPeerIntact() throws Exception {
        var ticketService = mock(RoomTicketService.class);
        var roomId = UUID.randomUUID().toString();
        when(ticketService.redeem("slow")).thenReturn(new Binding(1, UUID.randomUUID(), roomId));
        when(ticketService.redeem("fast")).thenReturn(new Binding(2, UUID.randomUUID(), roomId));
        var metrics = new SimpleMeterRegistry();
        var callback = new AtomicReference<Consumer<RoomEvents.Message>>();
        var subscribed = new AtomicReference<Runnable>();
        var registered = new CountDownLatch(1);
        RoomMessageBroadcast broadcast = (id, events, ready, disconnected) -> {
            callback.set(events);
            subscribed.set(ready);
            registered.countDown();
            return () -> {};
        };
        var handler = new RoomSocketHandler(ticketService, mock(AuthSessionStore.class), broadcast,
                metrics, json,
                8, 4, 16, 5, 15, 5000, 0, 20, 16384, 5, 8, 10);

        var slow = mock(WebSocketSession.class);
        when(slow.getId()).thenReturn("slow");
        when(slow.isOpen()).thenReturn(true);
        var fast = mock(WebSocketSession.class);
        when(fast.getId()).thenReturn("fast");
        when(fast.isOpen()).thenReturn(true);

        var fastEvents = new LinkedBlockingQueue<String>();
        var slowEvents = new LinkedBlockingQueue<String>();
        var slowReady = new CountDownLatch(1);
        var slowFirstWrite = new CountDownLatch(1);
        var releaseSlow = new CountDownLatch(1);
        var closed = new LinkedBlockingQueue<CloseStatus>();

        doAnswer(call -> {
            var frame = json.readTree(((TextMessage) call.getArgument(0)).getPayload());
            if (frame.get("type").asString().equals("ready")) {
                slowReady.countDown();
            } else {
                String content = frame.get("content").asString();
                if (content.equals("m1")) {
                    slowFirstWrite.countDown();
                    assertThat(releaseSlow.await(5, TimeUnit.SECONDS)).isTrue();
                }
                slowEvents.add(content);
            }
            return null;
        }).when(slow).sendMessage(any());
        doAnswer(call -> {
            closed.add(call.getArgument(0));
            return null;
        }).when(slow).close(any(CloseStatus.class));
        doAnswer(call -> {
            var frame = json.readTree(((TextMessage) call.getArgument(0)).getPayload());
            fastEvents.add(frame.get("type").asString().equals("ready") ? "ready" : frame.get("content").asString());
            return null;
        }).when(fast).sendMessage(any());

        try {
            handler.afterConnectionEstablished(slow);
            handler.afterConnectionEstablished(fast);
            handler.handleMessage(slow, new TextMessage("{\"type\":\"auth\",\"ticket\":\"slow\"}"));
            handler.handleMessage(fast, new TextMessage("{\"type\":\"auth\",\"ticket\":\"fast\"}"));
            assertThat(registered.await(2, TimeUnit.SECONDS)).isTrue();
            subscribed.get().run();
            assertThat(slowReady.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(fastEvents.poll(2, TimeUnit.SECONDS)).isEqualTo("ready");

            for (int i = 1; i <= 20; i++) {
                String content = "m" + i;
                callback.get().accept(msg(i, content));
                assertThat(fastEvents.poll(2, TimeUnit.SECONDS)).isEqualTo(content);
                if (i == 1) {
                    assertThat(slowFirstWrite.await(2, TimeUnit.SECONDS)).isTrue();
                }
            }
            releaseSlow.countDown();

            List<String> receivedBySlow = new ArrayList<>();
            while (true) {
                String item = slowEvents.poll(2, TimeUnit.SECONDS);
                if (item == null) break;
                receivedBySlow.add(item);
                if (item.equals("m20")) break;
            }
            assertThat(closed.poll(150, TimeUnit.MILLISECONDS)).isNull();
            assertThat(receivedBySlow).startsWith("m1").endsWith("m20");
            // 除正在写的 m1 外，丢旧后应连续保留最新 8 条（m13..m20，且 >= retainMessages=5）
            assertThat(receivedBySlow.subList(1, receivedBySlow.size()))
                    .containsExactly("m13", "m14", "m15", "m16", "m17", "m18", "m19", "m20");
            assertThat(metrics.counter("liveflow.room.ws.dropped.messages", "reason", "overflow").count())
                    .isEqualTo(11.0);
        } finally {
            releaseSlow.countDown();
            handler.stop();
        }
    }

    @Test
    void keepsSmallStaleBacklogWithoutDropping() throws Exception {
        var ticketService = mock(RoomTicketService.class);
        var roomId = UUID.randomUUID().toString();
        when(ticketService.redeem("slow")).thenReturn(new Binding(1, UUID.randomUUID(), roomId));
        var metrics = new SimpleMeterRegistry();
        var callback = new AtomicReference<Consumer<RoomEvents.Message>>();
        var subscribed = new AtomicReference<Runnable>();
        var registered = new CountDownLatch(1);
        RoomMessageBroadcast broadcast = (id, events, ready, disconnected) -> {
            callback.set(events);
            subscribed.set(ready);
            registered.countDown();
            return () -> {};
        };
        var handler = new RoomSocketHandler(ticketService, mock(AuthSessionStore.class), broadcast,
                metrics, json,
                8, 4, 16, 5, 15, 5000, 0, 20, 16384, 5, 10, 1);

        var slow = mock(WebSocketSession.class);
        when(slow.getId()).thenReturn("slow");
        when(slow.isOpen()).thenReturn(true);
        var slowEvents = new LinkedBlockingQueue<String>();
        var slowReady = new CountDownLatch(1);
        var slowFirstWrite = new CountDownLatch(1);
        var releaseSlow = new CountDownLatch(1);
        var closed = new LinkedBlockingQueue<CloseStatus>();

        doAnswer(call -> {
            var frame = json.readTree(((TextMessage) call.getArgument(0)).getPayload());
            if (frame.get("type").asString().equals("ready")) {
                slowReady.countDown();
            } else {
                String content = frame.get("content").asString();
                if (content.equals("m1")) {
                    slowFirstWrite.countDown();
                    assertThat(releaseSlow.await(5, TimeUnit.SECONDS)).isTrue();
                }
                slowEvents.add(content);
            }
            return null;
        }).when(slow).sendMessage(any());
        doAnswer(call -> {
            closed.add(call.getArgument(0));
            return null;
        }).when(slow).close(any(CloseStatus.class));

        try {
            handler.afterConnectionEstablished(slow);
            handler.handleMessage(slow, new TextMessage("{\"type\":\"auth\",\"ticket\":\"slow\"}"));
            assertThat(registered.await(2, TimeUnit.SECONDS)).isTrue();
            subscribed.get().run();
            assertThat(slowReady.await(2, TimeUnit.SECONDS)).isTrue();

            callback.get().accept(msg(1, "m1"));
            assertThat(slowFirstWrite.await(2, TimeUnit.SECONDS)).isTrue();
            // 仅积压 3 条（< retainMessages=5），等待超过 1 秒滞留阈值后释放
            callback.get().accept(msg(2, "m2"));
            callback.get().accept(msg(3, "m3"));
            callback.get().accept(msg(4, "m4"));
            Thread.sleep(1150);
            releaseSlow.countDown();

            List<String> received = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                received.add(slowEvents.poll(2, TimeUnit.SECONDS));
            }
            assertThat(received).containsExactly("m1", "m2", "m3", "m4");
            assertThat(closed.poll(150, TimeUnit.MILLISECONDS)).isNull();
            assertThat(metrics.counter("liveflow.room.ws.dropped.messages", "reason", "stale").count()).isZero();
        } finally {
            releaseSlow.countDown();
            handler.stop();
        }
    }

    @Test
    void skipsStaleHeadFramesWhenRemainingMeetsRetainFloor() throws Exception {
        var ticketService = mock(RoomTicketService.class);
        var roomId = UUID.randomUUID().toString();
        when(ticketService.redeem("slow")).thenReturn(new Binding(1, UUID.randomUUID(), roomId));
        var metrics = new SimpleMeterRegistry();
        var callback = new AtomicReference<Consumer<RoomEvents.Message>>();
        var subscribed = new AtomicReference<Runnable>();
        var registered = new CountDownLatch(1);
        RoomMessageBroadcast broadcast = (id, events, ready, disconnected) -> {
            callback.set(events);
            subscribed.set(ready);
            registered.countDown();
            return () -> {};
        };
        var handler = new RoomSocketHandler(ticketService, mock(AuthSessionStore.class), broadcast,
                metrics, json,
                8, 4, 20, 5, 15, 5000, 0, 20, 16384, 5, 15, 1);

        var slow = mock(WebSocketSession.class);
        when(slow.getId()).thenReturn("slow");
        when(slow.isOpen()).thenReturn(true);
        var slowEvents = new LinkedBlockingQueue<String>();
        var slowReady = new CountDownLatch(1);
        var slowFirstWrite = new CountDownLatch(1);
        var releaseSlow = new CountDownLatch(1);
        var closed = new LinkedBlockingQueue<CloseStatus>();

        doAnswer(call -> {
            var frame = json.readTree(((TextMessage) call.getArgument(0)).getPayload());
            if (frame.get("type").asString().equals("ready")) {
                slowReady.countDown();
            } else {
                String content = frame.get("content").asString();
                if (content.equals("m1")) {
                    slowFirstWrite.countDown();
                    assertThat(releaseSlow.await(5, TimeUnit.SECONDS)).isTrue();
                }
                slowEvents.add(content);
            }
            return null;
        }).when(slow).sendMessage(any());
        doAnswer(call -> {
            closed.add(call.getArgument(0));
            return null;
        }).when(slow).close(any(CloseStatus.class));

        try {
            handler.afterConnectionEstablished(slow);
            handler.handleMessage(slow, new TextMessage("{\"type\":\"auth\",\"ticket\":\"slow\"}"));
            assertThat(registered.await(2, TimeUnit.SECONDS)).isTrue();
            subscribed.get().run();
            assertThat(slowReady.await(2, TimeUnit.SECONDS)).isTrue();

            callback.get().accept(msg(1, "m1"));
            assertThat(slowFirstWrite.await(2, TimeUnit.SECONDS)).isTrue();
            // 入队 8 条（未超 maxQueuedMessages=15，不触发入队淘汰），滞留超过 1 秒后释放
            for (int i = 2; i <= 9; i++) {
                callback.get().accept(msg(i, "m" + i));
            }
            Thread.sleep(1150);
            releaseSlow.countDown();

            List<String> received = new ArrayList<>();
            while (true) {
                String item = slowEvents.poll(2, TimeUnit.SECONDS);
                if (item == null) break;
                received.add(item);
                if (item.equals("m9")) break;
            }
            assertThat(closed.poll(150, TimeUnit.MILLISECONDS)).isNull();
            // 跳过 m2..m4（3 条），精确保留最新 5 条 m5..m9
            assertThat(received).containsExactly("m1", "m5", "m6", "m7", "m8", "m9");
            assertThat(metrics.counter("liveflow.room.ws.dropped.messages", "reason", "stale").count()).isEqualTo(3.0);
        } finally {
            releaseSlow.countDown();
            handler.stop();
        }
    }

    @Test
    void preservesControlFramesWhenDroppingOldestDanmaku() throws Exception {
        var ticketService = mock(RoomTicketService.class);
        var roomId = UUID.randomUUID().toString();
        when(ticketService.redeem("slow")).thenReturn(new Binding(1, UUID.randomUUID(), roomId));
        var metrics = new SimpleMeterRegistry();
        var callback = new AtomicReference<Consumer<RoomEvents.Message>>();
        var subscribed = new AtomicReference<Runnable>();
        var disconnected = new AtomicReference<Runnable>();
        var registered = new CountDownLatch(1);
        RoomMessageBroadcast broadcast = (id, events, ready, connectionLost) -> {
            callback.set(events);
            subscribed.set(ready);
            disconnected.set(connectionLost);
            registered.countDown();
            return () -> {};
        };
        var handler = new RoomSocketHandler(ticketService, mock(AuthSessionStore.class), broadcast,
                metrics, json,
                8, 4, 10, 5, 15, 5000, 0, 20, 16384, 3, 5, 10);

        var slow = mock(WebSocketSession.class);
        when(slow.getId()).thenReturn("slow");
        when(slow.isOpen()).thenReturn(true);
        var slowEvents = new LinkedBlockingQueue<String>();
        var slowReady = new CountDownLatch(1);
        var slowFirstWrite = new CountDownLatch(1);
        var releaseSlow = new CountDownLatch(1);
        var closed = new LinkedBlockingQueue<CloseStatus>();

        doAnswer(call -> {
            var frame = json.readTree(((TextMessage) call.getArgument(0)).getPayload());
            String type = frame.get("type").asString();
            if (type.equals("ready")) {
                slowReady.countDown();
            } else if (type.equals("resync_required")) {
                slowEvents.add(type);
            } else {
                String content = frame.get("content").asString();
                if (content.equals("m1")) {
                    slowFirstWrite.countDown();
                    assertThat(releaseSlow.await(5, TimeUnit.SECONDS)).isTrue();
                }
                slowEvents.add(content);
            }
            return null;
        }).when(slow).sendMessage(any());
        doAnswer(call -> {
            closed.add(call.getArgument(0));
            return null;
        }).when(slow).close(any(CloseStatus.class));

        try {
            handler.afterConnectionEstablished(slow);
            handler.handleMessage(slow, new TextMessage("{\"type\":\"auth\",\"ticket\":\"slow\"}"));
            assertThat(registered.await(2, TimeUnit.SECONDS)).isTrue();
            subscribed.get().run();
            assertThat(slowReady.await(2, TimeUnit.SECONDS)).isTrue();

            callback.get().accept(msg(1, "m1"));
            assertThat(slowFirstWrite.await(2, TimeUnit.SECONDS)).isTrue();
            disconnected.get().run();
            callback.get().accept(msg(2, "missed while disconnected"));
            subscribed.get().run();
            for (int i = 2; i <= 11; i++) {
                callback.get().accept(msg(i, "m" + i));
            }
            releaseSlow.countDown();

            List<String> received = new ArrayList<>();
            while (true) {
                String item = slowEvents.poll(2, TimeUnit.SECONDS);
                if (item == null) break;
                received.add(item);
                if (item.equals("m11")) break;
            }
            assertThat(closed.poll(150, TimeUnit.MILLISECONDS)).isNull();
            assertThat(received).containsExactly("m1", "m7", "m8", "m9", "m10", "m11");
            assertThat(metrics.counter("liveflow.room.ws.dropped.messages", "reason", "overflow").count()).isEqualTo(5.0);
        } finally {
            releaseSlow.countDown();
            handler.stop();
        }
    }

    @Test
    void closesConnectionAndReleasesCapacityOnWriteFailure() throws Exception {
        var ticketService = mock(RoomTicketService.class);
        var roomId = UUID.randomUUID().toString();
        when(ticketService.redeem("dead")).thenReturn(new Binding(1, UUID.randomUUID(), roomId));
        when(ticketService.redeem("next")).thenReturn(new Binding(2, UUID.randomUUID(), roomId));
        var callback = new AtomicReference<Consumer<RoomEvents.Message>>();
        var subscribed = new AtomicReference<Runnable>();
        var registered = new CountDownLatch(1);
        RoomMessageBroadcast broadcast = (id, events, ready, disconnected) -> {
            callback.set(events);
            subscribed.set(ready);
            registered.countDown();
            return () -> {};
        };
        // connectionLimit=1，验证死连接关闭后必须释放连接许可
        var handler = new RoomSocketHandler(ticketService, mock(AuthSessionStore.class), broadcast,
                new SimpleMeterRegistry(), json,
                1, 1, 16, 5, 15, 5000, 0, 20, 16384, 5, 10, 2);

        var dead = mock(WebSocketSession.class);
        when(dead.getId()).thenReturn("dead");
        when(dead.isOpen()).thenReturn(true);
        var deadReady = new CountDownLatch(1);
        var deadClosed = new CountDownLatch(1);
        doAnswer(call -> {
            var frame = json.readTree(((TextMessage) call.getArgument(0)).getPayload());
            if (frame.get("type").asString().equals("ready")) {
                deadReady.countDown();
                return null;
            }
            throw new IOException("simulated write timeout");
        }).when(dead).sendMessage(any());
        doAnswer(call -> {
            deadClosed.countDown();
            return null;
        }).when(dead).close(any(CloseStatus.class));

        var next = mock(WebSocketSession.class);
        when(next.getId()).thenReturn("next");
        when(next.isOpen()).thenReturn(true);
        var nextReady = new CountDownLatch(1);
        doAnswer(call -> {
            var frame = json.readTree(((TextMessage) call.getArgument(0)).getPayload());
            if (frame.get("type").asString().equals("ready")) nextReady.countDown();
            return null;
        }).when(next).sendMessage(any());

        try {
            handler.afterConnectionEstablished(dead);
            handler.handleMessage(dead, new TextMessage("{\"type\":\"auth\",\"ticket\":\"dead\"}"));
            assertThat(registered.await(2, TimeUnit.SECONDS)).isTrue();
            subscribed.get().run();
            assertThat(deadReady.await(2, TimeUnit.SECONDS)).isTrue();

            callback.get().accept(msg(1, "boom"));
            assertThat(deadClosed.await(2, TimeUnit.SECONDS)).isTrue();

            // 稍等 finally 释放 capacity 许可后，新连接应能正常接入并收到 ready
            Thread.sleep(100);
            handler.afterConnectionEstablished(next);
            handler.handleMessage(next, new TextMessage("{\"type\":\"auth\",\"ticket\":\"next\"}"));
            assertThat(nextReady.await(2, TimeUnit.SECONDS)).isTrue();
        } finally {
            handler.stop();
        }
    }

    @Test
    void pingPrioritizedAheadOfQueuedDanmakuAndDoesNotTimeoutWhileQueued() throws Exception {
        var ticketService = mock(RoomTicketService.class);
        var roomId = UUID.randomUUID().toString();
        when(ticketService.redeem("slow")).thenReturn(new Binding(1, UUID.randomUUID(), roomId));
        var callback = new AtomicReference<Consumer<RoomEvents.Message>>();
        var subscribed = new AtomicReference<Runnable>();
        var registered = new CountDownLatch(1);
        RoomMessageBroadcast broadcast = (id, events, ready, disconnected) -> {
            callback.set(events);
            subscribed.set(ready);
            registered.countDown();
            return () -> {};
        };
        // 心跳间隔 80ms、Pong 超时 120ms，便于确定性验证排队超过 120ms 不误杀且 Ping 优先插队
        var handler = new RoomSocketHandler(ticketService, mock(AuthSessionStore.class), broadcast,
                new SimpleMeterRegistry(), json,
                8, 4, 16, 5, 60, 5000, 0, 20, 16384, 50, 100, 10, 80, 120);

        var slow = mock(WebSocketSession.class);
        when(slow.getId()).thenReturn("slow");
        when(slow.isOpen()).thenReturn(true);
        var sentOrder = new LinkedBlockingQueue<String>();
        var readyLatch = new CountDownLatch(1);
        var firstWriteStarted = new CountDownLatch(1);
        var releaseFirstWrite = new CountDownLatch(1);
        var closed = new LinkedBlockingQueue<CloseStatus>();

        doAnswer(call -> {
            Object arg = call.getArgument(0);
            if (arg instanceof PingMessage) {
                sentOrder.add("PING");
                handler.handleMessage(slow, new PongMessage());
            } else {
                var frame = json.readTree(((TextMessage) arg).getPayload());
                if (frame.get("type").asString().equals("ready")) {
                    readyLatch.countDown();
                } else {
                    String content = frame.get("content").asString();
                    if (content.equals("m1")) {
                        firstWriteStarted.countDown();
                        assertThat(releaseFirstWrite.await(5, TimeUnit.SECONDS)).isTrue();
                    }
                    sentOrder.add(content);
                }
            }
            return null;
        }).when(slow).sendMessage(any());
        doAnswer(call -> {
            closed.add(call.getArgument(0));
            return null;
        }).when(slow).close(any(CloseStatus.class));

        try {
            handler.afterConnectionEstablished(slow);
            handler.handleMessage(slow, new TextMessage("{\"type\":\"auth\",\"ticket\":\"slow\"}"));
            assertThat(registered.await(2, TimeUnit.SECONDS)).isTrue();
            subscribed.get().run();
            assertThat(readyLatch.await(2, TimeUnit.SECONDS)).isTrue();

            callback.get().accept(msg(1, "m1"));
            assertThat(firstWriteStarted.await(2, TimeUnit.SECONDS)).isTrue();
            callback.get().accept(msg(2, "m2"));
            callback.get().accept(msg(3, "m3"));

            // 等待超过心跳间隔与 120ms 超时阈值，确认阻塞写排队期不误杀（无需手工 maintain）
            Thread.sleep(250);
            assertThat(closed.poll(50, TimeUnit.MILLISECONDS)).isNull();

            releaseFirstWrite.countDown();
            List<String> order = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                order.add(sentOrder.poll(2, TimeUnit.SECONDS));
            }
            // m1 写完后 Ping 必须插队先于 m2、m3 发出
            assertThat(order).containsExactly("m1", "PING", "m2", "m3");
            assertThat(closed.poll(150, TimeUnit.MILLISECONDS)).isNull();
        } finally {
            releaseFirstWrite.countDown();
            handler.stop();
        }
    }

    @Test
    void pongArrivingBeforePingSendReturnsDoesNotTriggerFalseTimeout() throws Exception {
        var ticketService = mock(RoomTicketService.class);
        var roomId = UUID.randomUUID().toString();
        when(ticketService.redeem("fast-pong")).thenReturn(new Binding(1, UUID.randomUUID(), roomId));
        var subscribed = new AtomicReference<Runnable>();
        var registered = new CountDownLatch(1);
        RoomMessageBroadcast broadcast = (id, events, ready, disconnected) -> {
            subscribed.set(ready);
            registered.countDown();
            return () -> {};
        };
        var handler = new RoomSocketHandler(ticketService, mock(AuthSessionStore.class), broadcast,
                new SimpleMeterRegistry(), json,
                8, 4, 16, 5, 60, 5000, 0, 20, 16384, 50, 100, 10, 80, 120);

        var socket = mock(WebSocketSession.class);
        when(socket.getId()).thenReturn("fast-pong");
        when(socket.isOpen()).thenReturn(true);
        var readyLatch = new CountDownLatch(1);
        var pingSent = new CountDownLatch(1);
        var closed = new LinkedBlockingQueue<CloseStatus>();

        doAnswer(call -> {
            Object arg = call.getArgument(0);
            if (arg instanceof PingMessage) {
                // 模拟对端极快回复 Pong：在 sendMessage(Ping) 尚未返回前就触发了 handlePongMessage
                handler.handleMessage(socket, new PongMessage());
                pingSent.countDown();
            } else {
                var frame = json.readTree(((TextMessage) arg).getPayload());
                if (frame.get("type").asString().equals("ready")) readyLatch.countDown();
            }
            return null;
        }).when(socket).sendMessage(any());
        doAnswer(call -> {
            closed.add(call.getArgument(0));
            return null;
        }).when(socket).close(any(CloseStatus.class));

        try {
            handler.afterConnectionEstablished(socket);
            handler.handleMessage(socket, new TextMessage("{\"type\":\"auth\",\"ticket\":\"fast-pong\"}"));
            assertThat(registered.await(2, TimeUnit.SECONDS)).isTrue();
            subscribed.get().run();
            assertThat(readyLatch.await(2, TimeUnit.SECONDS)).isTrue();

            // 事件驱动 awaitNanos 在 80ms 后自动发出 Ping，回调内同步收到 Pong；再等超过 120ms 确认不发生假超时
            assertThat(pingSent.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(closed.poll(220, TimeUnit.MILLISECONDS)).isNull();
        } finally {
            handler.stop();
        }
    }

    @Test
    void closesConnectionWithSessionNotReliableWhenPongTimesOutAfterPingSent() throws Exception {
        var ticketService = mock(RoomTicketService.class);
        var roomId = UUID.randomUUID().toString();
        when(ticketService.redeem("silent")).thenReturn(new Binding(1, UUID.randomUUID(), roomId));
        var subscribed = new AtomicReference<Runnable>();
        var registered = new CountDownLatch(1);
        RoomMessageBroadcast broadcast = (id, events, ready, disconnected) -> {
            subscribed.set(ready);
            registered.countDown();
            return () -> {};
        };
        var handler = new RoomSocketHandler(ticketService, mock(AuthSessionStore.class), broadcast,
                new SimpleMeterRegistry(), json,
                8, 4, 16, 5, 60, 5000, 0, 20, 16384, 50, 100, 10, 80, 120);

        var socket = mock(WebSocketSession.class);
        when(socket.getId()).thenReturn("silent");
        when(socket.isOpen()).thenReturn(true);
        var readyLatch = new CountDownLatch(1);
        var pingSent = new CountDownLatch(1);
        var closed = new LinkedBlockingQueue<CloseStatus>();

        doAnswer(call -> {
            Object arg = call.getArgument(0);
            if (arg instanceof PingMessage) {
                pingSent.countDown();
            } else {
                var frame = json.readTree(((TextMessage) arg).getPayload());
                if (frame.get("type").asString().equals("ready")) readyLatch.countDown();
            }
            return null;
        }).when(socket).sendMessage(any());
        doAnswer(call -> {
            closed.add(call.getArgument(0));
            return null;
        }).when(socket).close(any(CloseStatus.class));

        try {
            handler.afterConnectionEstablished(socket);
            handler.handleMessage(socket, new TextMessage("{\"type\":\"auth\",\"ticket\":\"silent\"}"));
            assertThat(registered.await(2, TimeUnit.SECONDS)).isTrue();
            subscribed.get().run();
            assertThat(readyLatch.await(2, TimeUnit.SECONDS)).isTrue();

            // 事件驱动 awaitNanos 在 80ms 后自动发出 Ping，120ms 内未收到 Pong 自动以 SESSION_NOT_RELIABLE 关闭
            assertThat(pingSent.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(closed.poll(2, TimeUnit.SECONDS)).isEqualTo(CloseStatus.SESSION_NOT_RELIABLE);
        } finally {
            handler.stop();
        }
    }

    @Test
    void rejoinDuringUnsubscribeWaitsForRetirementAndResubscribes() throws Exception {
        var ticketService = mock(RoomTicketService.class);
        var roomId = UUID.randomUUID().toString();
        when(ticketService.redeem("u1")).thenReturn(new Binding(1, UUID.randomUUID(), roomId));
        when(ticketService.redeem("u2")).thenReturn(new Binding(2, UUID.randomUUID(), roomId));

        var subscribeCount = new java.util.concurrent.atomic.AtomicInteger();
        var cancelStarted = new CountDownLatch(1);
        var releaseCancel = new CountDownLatch(1);
        var secondSubscribed = new CountDownLatch(1);

        RoomMessageBroadcast broadcast = (id, events, ready, disconnected) -> {
            int n = subscribeCount.incrementAndGet();
            ready.run();
            if (n == 2) secondSubscribed.countDown();
            return () -> {
                if (n == 1) {
                    cancelStarted.countDown();
                    try {
                        releaseCancel.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                }
            };
        };

        var handler = new RoomSocketHandler(ticketService, mock(AuthSessionStore.class), broadcast,
                new SimpleMeterRegistry(), json,
                8, 4, 16, 5000, 60000, 5000, 0, 20, 16384, 50, 100, 10, 20000, 10000, 50);

        var s1 = mock(WebSocketSession.class);
        when(s1.getId()).thenReturn("u1");
        when(s1.isOpen()).thenReturn(true);
        var r1 = new CountDownLatch(1);
        doAnswer(call -> {
            var frame = json.readTree(((TextMessage) call.getArgument(0)).getPayload());
            if ("ready".equals(frame.get("type").asString())) r1.countDown();
            return null;
        }).when(s1).sendMessage(any());

        var s2 = mock(WebSocketSession.class);
        when(s2.getId()).thenReturn("u2");
        when(s2.isOpen()).thenReturn(true);
        var r2 = new CountDownLatch(1);
        doAnswer(call -> {
            var frame = json.readTree(((TextMessage) call.getArgument(0)).getPayload());
            if ("ready".equals(frame.get("type").asString())) r2.countDown();
            return null;
        }).when(s2).sendMessage(any());

        try {
            handler.afterConnectionEstablished(s1);
            handler.handleMessage(s1, new TextMessage("{\"type\":\"auth\",\"ticket\":\"u1\"}"));
            assertThat(r1.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(subscribeCount.get()).isEqualTo(1);

            // u1 离开，50ms 后触发锁外异步退订并阻塞在 cancel 中
            handler.afterConnectionClosed(s1, CloseStatus.NORMAL);
            assertThat(cancelStarted.await(2, TimeUnit.SECONDS)).isTrue();

            // 退订进行中，u2 重新进房：必须等待旧退订完成后才发起第 2 次订阅
            handler.afterConnectionEstablished(s2);
            handler.handleMessage(s2, new TextMessage("{\"type\":\"auth\",\"ticket\":\"u2\"}"));
            assertThat(secondSubscribed.await(120, TimeUnit.MILLISECONDS)).isFalse();
            assertThat(subscribeCount.get()).isEqualTo(1);

            releaseCancel.countDown();
            assertThat(secondSubscribed.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(r2.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(subscribeCount.get()).isEqualTo(2);
        } finally {
            releaseCancel.countDown();
            handler.stop();
        }
    }

    @Test
    void batchSessionRecheckClosesReplacedSessionAndKeepsActiveSession() throws Exception {
        var ticketService = mock(RoomTicketService.class);
        var sessionStore = mock(AuthSessionStore.class);
        var roomId = UUID.randomUUID().toString();
        UUID sidActive = UUID.randomUUID();
        UUID sidReplaced = UUID.randomUUID();
        when(ticketService.redeem("active")).thenReturn(new Binding(1, sidActive, roomId));
        when(ticketService.redeem("replaced")).thenReturn(new Binding(2, sidReplaced, roomId));
        when(sessionStore.checkCurrentBatch(any())).thenAnswer(inv -> {
            List<AuthSessionStore.SessionTarget> targets = inv.getArgument(0);
            return targets.stream()
                    .map(t -> t.sessionId().equals(sidReplaced)
                            ? AuthSessionStore.SessionState.REPLACED
                            : AuthSessionStore.SessionState.ACTIVE)
                    .toList();
        });
        RoomMessageBroadcast broadcast = (id, events, ready, disconnected) -> {
            ready.run();
            return () -> {};
        };
        var handler = new RoomSocketHandler(ticketService, sessionStore, broadcast,
                new SimpleMeterRegistry(), json,
                8, 4, 16, 5000, 40, 5000, 0, 20, 16384, 50, 100, 10, 20000, 10000, 5000);

        var sActive = mock(WebSocketSession.class);
        when(sActive.getId()).thenReturn("active");
        when(sActive.isOpen()).thenReturn(true);
        var activeReady = new CountDownLatch(1);
        var activeClosed = new LinkedBlockingQueue<CloseStatus>();
        doAnswer(call -> {
            var frame = json.readTree(((TextMessage) call.getArgument(0)).getPayload());
            if ("ready".equals(frame.get("type").asString())) activeReady.countDown();
            return null;
        }).when(sActive).sendMessage(any());
        doAnswer(call -> {
            activeClosed.add(call.getArgument(0));
            return null;
        }).when(sActive).close(any(CloseStatus.class));

        var sReplaced = mock(WebSocketSession.class);
        when(sReplaced.getId()).thenReturn("replaced");
        when(sReplaced.isOpen()).thenReturn(true);
        var replacedReady = new CountDownLatch(1);
        var replacedErrorCode = new LinkedBlockingQueue<String>();
        var replacedClosed = new LinkedBlockingQueue<CloseStatus>();
        doAnswer(call -> {
            var frame = json.readTree(((TextMessage) call.getArgument(0)).getPayload());
            String type = frame.get("type").asString();
            if ("ready".equals(type)) replacedReady.countDown();
            else if ("error".equals(type)) replacedErrorCode.add(frame.get("code").asString());
            return null;
        }).when(sReplaced).sendMessage(any());
        doAnswer(call -> {
            replacedClosed.add(call.getArgument(0));
            return null;
        }).when(sReplaced).close(any(CloseStatus.class));

        try {
            handler.afterConnectionEstablished(sActive);
            handler.afterConnectionEstablished(sReplaced);
            handler.handleMessage(sActive, new TextMessage("{\"type\":\"auth\",\"ticket\":\"active\"}"));
            handler.handleMessage(sReplaced, new TextMessage("{\"type\":\"auth\",\"ticket\":\"replaced\"}"));
            assertThat(activeReady.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(replacedReady.await(2, TimeUnit.SECONDS)).isTrue();

            Thread.sleep(60);
            handler.recheckSessions();

            assertThat(replacedErrorCode.poll(2, TimeUnit.SECONDS)).isEqualTo("AUTH_SESSION_REPLACED");
            assertThat(replacedClosed.poll(2, TimeUnit.SECONDS)).isEqualTo(CloseStatus.POLICY_VIOLATION);
            assertThat(activeClosed.poll(150, TimeUnit.MILLISECONDS)).isNull();
        } finally {
            handler.stop();
        }
    }
}
