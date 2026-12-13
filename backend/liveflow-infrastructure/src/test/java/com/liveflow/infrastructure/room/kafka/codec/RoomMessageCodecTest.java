package com.liveflow.infrastructure.room.kafka.codec;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.liveflow.core.room.message.model.RoomMessage;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** 独立检查生产和消费共用的 JSON 协议，避免两端一起改错却仍能互相解析。 */
class RoomMessageCodecTest {
    private final JsonMapper json = JsonMapper.builder().build();
    private final RoomMessageCodec codec = new RoomMessageCodec(json);
    private final RoomMessage message = new RoomMessage(
            UUID.randomUUID(), UUID.randomUUID(), Long.MAX_VALUE, Long.MAX_VALUE - 1,
            "弹幕😀", Instant.parse("2026-12-11T01:02:03.123456789Z"));

    @Test
    void preservesVersionAndStringIdentifiers() {
        String payload = codec.encode(message);
        JsonNode event = json.readTree(payload);
        assertTrue(event.get("schemaVersion").isIntegralNumber());
        assertEquals(1, event.get("schemaVersion").asInt());
        assertTrue(event.get("roomSeq").isString());
        assertTrue(event.get("senderId").isString());
        assertEquals(Long.toString(message.roomSeq()), event.get("roomSeq").asString());
        assertEquals(Long.toString(message.senderId()), event.get("senderId").asString());
        assertEquals(message, codec.decode(payload));
    }

    @Test
    void rejectsUnsupportedVersionDuplicateFieldsAndTrailingJson() {
        String payload = codec.encode(message);
        String unsupported = payload.replace("\"schemaVersion\":1", "\"schemaVersion\":2");
        assertThrows(InvalidRoomMessageException.class, () -> codec.decode(unsupported));
        String duplicate = "{\"content\":\"弹幕😀\"," + payload.substring(1);
        assertThrows(InvalidRoomMessageException.class, () -> codec.decode(duplicate));
        assertThrows(InvalidRoomMessageException.class, () -> codec.decode(payload + "{}"));
    }
}
