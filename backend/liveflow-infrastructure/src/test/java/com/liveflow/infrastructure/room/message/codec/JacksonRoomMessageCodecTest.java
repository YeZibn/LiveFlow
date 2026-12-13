package com.liveflow.infrastructure.room.message.codec;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.liveflow.core.room.message.exception.InvalidRoomMessageException;
import com.liveflow.core.room.message.model.RoomMessage;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** 独立检查生产和消费共用的 JSON 协议，避免两端一起改错却仍能互相解析。 */
class JacksonRoomMessageCodecTest {
    /** 复用应用配置的 JSON 映射器，保持协议字段编码一致。 */
    private final JsonMapper jsonMapper = JsonMapper.builder().build();
    /** 负责业务消息和传输载荷之间的转换。 */
    private final JacksonRoomMessageCodec jacksonRoomMessageCodec = new JacksonRoomMessageCodec(jsonMapper);
    /** 解码后的弹幕。 */
    private final RoomMessage message = new RoomMessage(
            UUID.randomUUID(), UUID.randomUUID(), Long.MAX_VALUE, Long.MAX_VALUE - 1,
            "弹幕😀", Instant.parse("2026-12-11T01:02:03.123456789Z"));

    /** 检查编解码保留版本及字符串形式的标识。 */
    @Test
    void preservesVersionAndStringIdentifiers() {
        String payload = jacksonRoomMessageCodec.encode(message);
        JsonNode event = jsonMapper.readTree(payload);
        assertTrue(event.get("schemaVersion").isIntegralNumber());
        assertEquals(1, event.get("schemaVersion").asInt());
        assertTrue(event.get("roomSeq").isString());
        assertTrue(event.get("senderId").isString());
        assertEquals(Long.toString(message.roomSeq()), event.get("roomSeq").asString());
        assertEquals(Long.toString(message.senderId()), event.get("senderId").asString());
        assertEquals(message, jacksonRoomMessageCodec.decode(payload));
    }

    /** 拒绝未知版本、重复字段和拼接 JSON。 */
    @Test
    void rejectsUnsupportedVersionDuplicateFieldsAndTrailingJson() {
        String payload = jacksonRoomMessageCodec.encode(message);
        String unsupported = payload.replace("\"schemaVersion\":1", "\"schemaVersion\":2");
        assertThrows(InvalidRoomMessageException.class, () -> jacksonRoomMessageCodec.decode(unsupported));
        String duplicate = "{\"content\":\"弹幕😀\"," + payload.substring(1);
        assertThrows(InvalidRoomMessageException.class, () -> jacksonRoomMessageCodec.decode(duplicate));
        assertThrows(InvalidRoomMessageException.class, () -> jacksonRoomMessageCodec.decode(payload + "{}"));
    }
}
