package com.liveflow.api.room.message;

import com.liveflow.core.auth.session.AuthSessionStore;
import com.liveflow.core.room.message.RoomEvents.Message;
import com.liveflow.core.room.message.RoomMessageBroadcast;
import com.liveflow.core.room.message.RoomTicketService;
import com.liveflow.core.room.message.RoomTicketStore.Binding;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** 验证 RoomSocketHandler Kafka 式房间微批（时间窗口、条数上限、字节上限与关闭开关）。 */
class RoomSocketMicroBatchTest {

    private static final String ROOM_ID = "11111111-1111-4111-8111-111111111111";
    private final JsonMapper json = JsonMapper.builder().build();

    @Test
    void flushesImmediatelyWhenBatchMaxSizeReached() throws Exception {
        var sent = new LinkedBlockingQueue<JsonNode>();
        var listenerRef = new AtomicReference<Consumer<Message>>();
        var handler = createHandler(80, 3, 16384, sent, listenerRef);
        try {
            var listener = listenerRef.get();
            listener.accept(msg("1", "合包A"));
            listener.accept(msg("2", "合包B"));
            assertThat(sent.poll(25, TimeUnit.MILLISECONDS)).isNull();

            listener.accept(msg("3", "合包C"));
            JsonNode batch = sent.poll(1, TimeUnit.SECONDS);
            assertThat(batch).isNotNull();
            assertThat(batch.get("type").asString()).isEqualTo("messages");
            assertThat(batch.get("items").size()).isEqualTo(3);
            assertThat(batch.get("items").get(0).get("roomSeq").asString()).isEqualTo("1");
            assertThat(batch.get("items").get(2).get("roomSeq").asString()).isEqualTo("3");
            // 原 80ms 延时任务已被取消，窗口到期后不产生重复或空刷出
            assertThat(sent.poll(130, TimeUnit.MILLISECONDS)).isNull();
        } finally {
            handler.stop();
        }
    }

    @Test
    void flushesImmediatelyWhenBatchMaxBytesReached() throws Exception {
        var sent = new LinkedBlockingQueue<JsonNode>();
        var listenerRef = new AtomicReference<Consumer<Message>>();
        // 单条估算约 160 + 2*3 + 50*3 = 316 字节，2 条即超过 500 字节上限
        var handler = createHandler(500, 20, 500, sent, listenerRef);
        try {
            var listener = listenerRef.get();
            listener.accept(msg("1", "a".repeat(50)));
            assertThat(sent.poll(50, TimeUnit.MILLISECONDS)).isNull();

            listener.accept(msg("2", "b".repeat(50)));
            JsonNode batch = sent.poll(1, TimeUnit.SECONDS);
            assertThat(batch).isNotNull();
            assertThat(batch.get("type").asString()).isEqualTo("messages");
            assertThat(batch.get("items").size()).isEqualTo(2);
        } finally {
            handler.stop();
        }
    }

    @Test
    void windowExpiryFlushesSingleAsMessageAndMultipleAsMessagesWithoutResettingWindow() throws Exception {
        var sent = new LinkedBlockingQueue<JsonNode>();
        var listenerRef = new AtomicReference<Consumer<Message>>();
        var handler = createHandler(45, 20, 16384, sent, listenerRef);
        try {
            var listener = listenerRef.get();
            // 窗口内只有 1 条 -> 无需手工轮询，45ms 到期自动发单帧 message
            listener.accept(msg("1", "单条到期"));
            assertThat(sent.poll(15, TimeUnit.MILLISECONDS)).isNull();
            JsonNode single = sent.poll(500, TimeUnit.MILLISECONDS);
            assertThat(single).isNotNull();
            assertThat(single.get("type").asString()).isEqualTo("message");
            assertThat(single.get("roomSeq").asString()).isEqualTo("1");

            // 窗口内陆续来 2 条，第 2 条不重置定时器 -> 按第 1 条起算 45ms 自动合包发 messages
            listener.accept(msg("2", "批1"));
            Thread.sleep(20);
            listener.accept(msg("3", "批2"));
            JsonNode batch = sent.poll(500, TimeUnit.MILLISECONDS);
            assertThat(batch).isNotNull();
            assertThat(batch.get("type").asString()).isEqualTo("messages");
            assertThat(batch.get("items").size()).isEqualTo(2);
        } finally {
            handler.stop();
        }
    }

    @Test
    void zeroBatchWindowDisablesBatching() throws Exception {
        var sent = new LinkedBlockingQueue<JsonNode>();
        var listenerRef = new AtomicReference<Consumer<Message>>();
        var handler = createHandler(0, 20, 16384, sent, listenerRef);
        try {
            var listener = listenerRef.get();
            listener.accept(msg("1", "直发1"));
            listener.accept(msg("2", "直发2"));

            JsonNode f1 = sent.poll(1, TimeUnit.SECONDS);
            JsonNode f2 = sent.poll(1, TimeUnit.SECONDS);
            assertThat(f1.get("type").asString()).isEqualTo("message");
            assertThat(f2.get("type").asString()).isEqualTo("message");
        } finally {
            handler.stop();
        }
    }

    @Test
    void stopCancelsPendingBatchFlushTasks() throws Exception {
        var sent = new LinkedBlockingQueue<JsonNode>();
        var listenerRef = new AtomicReference<Consumer<Message>>();
        var handler = createHandler(60, 20, 16384, sent, listenerRef);
        listenerRef.get().accept(msg("1", "停机前未到期消息"));
        handler.stop();
        assertThat(sent.poll(120, TimeUnit.MILLISECONDS)).isNull();
    }

    @SuppressWarnings("unchecked")
    private RoomSocketHandler createHandler(long batchWindowMillis, int batchMaxSize, int batchMaxBytes,
            BlockingQueue<JsonNode> sent, AtomicReference<Consumer<Message>> listenerRef) throws Exception {
        var tickets = mock(RoomTicketService.class);
        var sessions = mock(AuthSessionStore.class);
        var broadcast = mock(RoomMessageBroadcast.class);
        var handler = new RoomSocketHandler(tickets, sessions, broadcast,
                new SimpleMeterRegistry(), json, 16, 8, 64, 5, 15, 5000,
                batchWindowMillis, batchMaxSize, batchMaxBytes);
        handler.start();

        String ticket = "a".repeat(43);
        when(tickets.redeem(ticket)).thenReturn(new Binding(1L, UUID.randomUUID(), ROOM_ID));
        when(broadcast.subscribe(eq(ROOM_ID), any(), any(), any())).thenAnswer(inv -> {
            Consumer<Message> onMessage = inv.getArgument(1);
            Runnable onSubscribed = inv.getArgument(2);
            listenerRef.set(onMessage);
            onSubscribed.run();
            return (Runnable) () -> {};
        });

        var socket = mock(WebSocketSession.class);
        when(socket.getId()).thenReturn("ws-" + UUID.randomUUID());
        when(socket.isOpen()).thenReturn(true);
        doAnswer(inv -> {
            TextMessage frame = inv.getArgument(0);
            sent.offer(json.readTree(frame.getPayload()));
            return null;
        }).when(socket).sendMessage(any(TextMessage.class));

        handler.afterConnectionEstablished(socket);
        handler.handleTextMessage(socket, new TextMessage("{\"type\":\"auth\",\"ticket\":\"" + ticket + "\"}"));
        JsonNode ready = sent.poll(1, TimeUnit.SECONDS);
        assertThat(ready).isNotNull();
        assertThat(ready.get("type").asString()).isEqualTo("ready");
        return handler;
    }

    private static Message msg(String seq, String content) {
        return new Message(seq, UUID.randomUUID(), "观众", content, "2026-12-04T06:30:00.000Z");
    }
}
