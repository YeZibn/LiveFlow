package com.liveflow.infrastructure.message;

import com.liveflow.core.room.RoomUuid;
import com.liveflow.core.room.message.RoomEvents;
import com.liveflow.core.room.message.RoomEvents.Accepted;
import com.liveflow.core.room.message.RoomEvents.Message;
import com.liveflow.core.room.message.RoomMessageService;
import java.time.Instant;
import java.util.UUID;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.json.JsonMapper;

/** 在各消费边界验证 Kafka 键和 V1 JSON 契约。 */
record RoomEventCodec(JsonMapper json, ObjectReader reader) {
    RoomEventCodec(JsonMapper json) {
        this(json, json.readerFor(JsonNode.class).with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS));
    }

    /**
     * @param key 房间分区键
     * @param value UTF-8 JSON
     * @return 可持久化和广播的正式事件
     */
    Accepted accepted(String key, String value) {
        var input = fields(value, "roomId", "roomSeq", "messageId", "userId", "senderName", "content", "sentAt");
        require(RoomUuid.isCanonical(input.get("messageId").asString()));
        Accepted event = json.treeToValue(input, Accepted.class);
        common(event.schemaVersion(), event.roomId(), event.userId());
        time(event.sentAt());
        number(event.roomSeq(), RoomEvents.MAX_SEQUENCE);
        require(event.roomId().equals(key) && id(event.messageId()) && name(event.senderName())
                && validContent(event.content()));
        return event;
    }

    /**
     * @param event 读自 Kafka 的正式事件
     * @return Redis 房间频道使用的公开 JSON
     */
    String encodeLive(Accepted event) {
        return json.writeValueAsString(new LiveMessage("message", event.roomSeq(), event.messageId(),
                event.senderName(), event.content(), event.sentAt()));
    }

    /**
     * @param value Redis 频道的 UTF-8 JSON
     * @return 可向浏览器广播的消息
     */
    Message decodeLive(String value) {
        var event = json.readValue(value, LiveMessage.class);
        require("message".equals(event.type()) && id(event.messageId()) && name(event.senderName())
                && validContent(event.content()));
        number(event.roomSeq(), RoomEvents.MAX_SEQUENCE);
        time(event.sentAt());
        return new Message(event.roomSeq(), event.messageId(), event.senderName(), event.content(), event.sentAt());
    }

    record LiveMessage(String type, String roomSeq, UUID messageId, String senderName,
            String content, String sentAt) {}

    private JsonNode fields(String value, String... textFields) {
        JsonNode input = reader.readValue(value);
        require(input != null && input.isObject() && input.path("schemaVersion").isIntegralNumber()
                && input.get("schemaVersion").asInt() == 1);
        for (String field : textFields) require(input.path(field).isString());
        return input;
    }

    private static void common(int version, String room, String user) {
        require(version == 1 && RoomUuid.isCanonical(room));
        number(user, Long.MAX_VALUE);
    }

    private static Instant time(String value) {
        Instant result = Instant.parse(value);
        require(RoomEvents.UTC_MILLIS.format(result).equals(value));
        return result;
    }

    private static void number(String value, long max) {
        long parsed = Long.parseLong(value);
        require(parsed > 0 && parsed <= max && Long.toString(parsed).equals(value));
    }

    private static boolean id(UUID value) {
        return value != null && RoomUuid.isCanonical(value.toString());
    }

    private static boolean name(String value) {
        return value != null && !value.isBlank() && value.codePointCount(0, value.length()) <= 32;
    }

    private static boolean validContent(String value) {
        return RoomMessageService.normalize(value).equals(value);
    }

    private static void require(boolean valid) {
        if (!valid) throw new IllegalArgumentException("不受支持的弹幕事件字段");
    }
}
