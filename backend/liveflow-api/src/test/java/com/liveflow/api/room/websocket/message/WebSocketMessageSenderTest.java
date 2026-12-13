package com.liveflow.api.room.websocket.message;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** 验证发送格式、慢连接的队列淘汰与发送异常传播。 */
class WebSocketMessageSenderTest {
    private final JsonMapper json = JsonMapper.builder().build();

    @Test
    void sendsBatchAndSkipsInvalidItems() throws Exception {
        WebSocketMessageQueue queue = new WebSocketMessageQueue(10);
        BlockingQueue<String> sent = new LinkedBlockingQueue<>();
        WebSocketSession socket = socket(message -> sent.add(message.getPayload()));
        queue.offer("{\"id\":1,\"extra\":{\"key\":true}}");
        queue.offer("bad json");
        queue.offer("42");
        queue.offer("{\"id\":2}");
        WebSocketMessageSender sender = new WebSocketMessageSender(json, 30, Duration.ofMillis(30));
        FutureTask<Void> sendingTask = send(sender, socket, queue);
        JsonNode frame = json.readTree(sent.poll(2, TimeUnit.SECONDS));
        assertEquals("messages", frame.get("type").asString());
        assertEquals(2, frame.get("messages").size());
        assertTrue(frame.get("messages").get(0).get("extra").get("key").asBoolean());
        assertEquals(2, frame.get("messages").get(1).get("id").asInt());
        queue.close();
        sendingTask.get(2, TimeUnit.SECONDS);
    }

    @Test
    void blockedSendAllowsQueueToDropOldestAndCloseClearsIt() throws Exception {
        WebSocketMessageQueue queue = new WebSocketMessageQueue(3);
        CountDownLatch sending = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        WebSocketSession socket = socket(message -> {
            sending.countDown();
            try { release.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); }
        });
        WebSocketMessageSender sender = new WebSocketMessageSender(json, 1, Duration.ZERO);
        FutureTask<Void> sendingTask = send(sender, socket, queue);
        try {
            queue.offer("{\"id\":0}");
            assertTrue(sending.await(2, TimeUnit.SECONDS));
            for (int i = 1; i <= 4; i++) queue.offer("{\"id\":" + i + "}");
            assertEquals(java.util.List.of("{\"id\":2}", "{\"id\":3}", "{\"id\":4}"), queue.snapshot());
            queue.close();
            assertTrue(queue.snapshot().isEmpty());
            assertFalse(queue.offer("late"));
        } finally { release.countDown(); queue.close(); }
        sendingTask.get(2, TimeUnit.SECONDS);
    }

    @Test
    void sendFailurePropagatesToConnectionThread() {
        WebSocketMessageQueue queue = new WebSocketMessageQueue(3);
        WebSocketSession socket = socket(message -> { throw new IOException("failed"); });
        WebSocketMessageSender sender = new WebSocketMessageSender(json, 1, Duration.ZERO);
        queue.offer("{}");
        assertThrows(IOException.class, () -> sender.sendLoop(socket, queue));
    }

    private FutureTask<Void> send(WebSocketMessageSender sender, WebSocketSession socket, WebSocketMessageQueue queue) {
        FutureTask<Void> task = new FutureTask<>(() -> {
            sender.sendLoop(socket, queue);
            return null;
        });
        Thread.startVirtualThread(task);
        return task;
    }

    private interface SendAction { void send(TextMessage message) throws IOException; }

    private WebSocketSession socket(SendAction action) {
        return (WebSocketSession) Proxy.newProxyInstance(WebSocketSession.class.getClassLoader(),
                new Class<?>[] {WebSocketSession.class}, (proxy, method, args) -> {
                    if (method.getName().equals("getId")) return "test";
                    if (method.getName().equals("isOpen")) return true;
                    if (method.getName().equals("sendMessage")) { action.send((TextMessage) args[0]); return null; }
                    return null;
                });
    }
}
