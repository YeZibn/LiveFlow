package com.liveflow.infrastructure.room.subscription.redis;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.infrastructure.room.broadcast.redis.channel.RoomMessageChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.DefaultMessage;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.data.redis.listener.Topic;
import tools.jackson.databind.json.JsonMapper;

/** 验证 RedisRoomSubscriber 在入口层过滤非法 JSON 与非对象消息，合法消息原样透传。 */
class RedisRoomSubscriberTest {
    @Test
    void filtersInvalidJsonAndNonObjectPayloadsBeforeDispatchingToRoom() {
        List<MessageListener> registered = new ArrayList<>();
        RedisMessageListenerContainer container = new RedisMessageListenerContainer() {
            @Override
            public void addMessageListener(MessageListener listener, Topic topic) {
                registered.add(listener);
            }

            @Override
            public void removeMessageListener(MessageListener listener, Topic topic) {
                registered.remove(listener);
            }
        };

        RedisRoomSubscriber subscriber = new RedisRoomSubscriber(
                container, (roomId, task) -> task.run(), JsonMapper.builder().build());
        UUID roomId = UUID.randomUUID();
        List<String> received = new ArrayList<>();
        var subscription = subscriber.subscribe(roomId, () -> {}, received::add);
        try {
            assertEquals(1, registered.size());
            MessageListener listener = registered.getFirst();
            byte[] channel = RoomMessageChannel.of(roomId).getBytes(StandardCharsets.UTF_8);

            for (String payload : List.of(
                    "{\"id\":1,\"extra\":{\"key\":true}}",
                    "bad json",
                    "42",
                    "[1,2,3]",
                    "{\"id\":1,\"id\":2}",
                    "{\"id\":1}{\"id\":2}",
                    "{\"id\":2}"
            )) {
                listener.onMessage(new DefaultMessage(channel, payload.getBytes(StandardCharsets.UTF_8)), null);
            }

            assertEquals(List.of("{\"id\":1,\"extra\":{\"key\":true}}", "{\"id\":2}"), received);
        } finally {
            subscription.unsubscribe();
            subscriber.shutdown();
        }
    }
}
