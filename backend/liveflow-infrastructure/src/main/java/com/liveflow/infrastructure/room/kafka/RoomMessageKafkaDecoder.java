package com.liveflow.infrastructure.room.kafka;

import com.liveflow.core.room.message.exception.RoomMessageFailure;
import com.liveflow.core.room.message.model.RoomMessage;
import com.liveflow.core.room.message.policy.MessageContentPolicy;
import com.liveflow.core.room.policy.RoomIdPolicy;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.json.JsonMapper;

/** 解析 Kafka 弹幕 JSON；当前只支持版本 1，不修改生产者发送的正文。 */
@Component
@Profile("kafka")
public class RoomMessageKafkaDecoder {
    private static final int SUPPORTED_SCHEMA_VERSION = 1;
    private final ObjectReader objectReader;

    /** @param jsonMapper 应用的 JSON 映射器 */
    public RoomMessageKafkaDecoder(JsonMapper jsonMapper) {
        // 避免重复字段或尾随内容使不同读取方对消息产生不同理解。
        this.objectReader = jsonMapper.readerFor(JsonNode.class)
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    }

    /**
     * 解析并检查必需字段，不重新申请序号或检查房间。
     * @param payload Kafka JSON 字符串
     * @return 可供历史仓储保存的弹幕
     * @throws InvalidRoomMessageException 消息格式或版本不符合当前契约
     */
    public RoomMessage decode(String payload) {
        if (payload == null) throw new InvalidRoomMessageException("弹幕消息为空");
        JsonNode root;
        try {
            root = objectReader.readValue(payload);
        } catch (JacksonException failure) {
            // 不将原始正文拼接到异常信息中。
            throw new InvalidRoomMessageException("弹幕消息 JSON 格式无效", failure);
        }
        if (root == null || !root.isObject()) throw new InvalidRoomMessageException("弹幕消息必须是 JSON 对象");
        JsonNode version = root.get("schemaVersion");
        if (version == null || !version.isIntegralNumber() || !version.canConvertToInt()
                || version.intValue() != SUPPORTED_SCHEMA_VERSION) {
            throw new InvalidRoomMessageException("弹幕消息版本不受支持");
        }
        try {
            UUID messageId = parseCanonicalUuidV4(requiredString(root, "messageId"));
            UUID roomId = RoomIdPolicy.parse(requiredString(root, "roomId"));
            long roomSeq = parsePositiveLong(requiredString(root, "roomSeq"));
            long senderId = parsePositiveLong(requiredString(root, "senderId"));
            String content = requiredString(root, "content");
            // 生产者发送的是已规范化正文，不在消费者中静默改写。
            if (!MessageContentPolicy.normalize(content).equals(content)) {
                throw new InvalidRoomMessageException("弹幕正文未规范化");
            }
            Instant createdAt = Instant.parse(requiredString(root, "createdAt"));
            return new RoomMessage(messageId, roomId, roomSeq, senderId, content, createdAt);
        } catch (RoomMessageFailure failure) {
            throw new InvalidRoomMessageException("弹幕正文不符合规则", failure);
        } catch (DateTimeParseException failure) {
            throw new InvalidRoomMessageException("弹幕创建时间格式无效", failure);
        } catch (IllegalArgumentException failure) {
            throw new InvalidRoomMessageException("弹幕字段格式无效", failure);
        }
    }

    /** 读取必填字符串；异常只包含字段名，不包含字段值。 */
    private String requiredString(JsonNode root, String fieldName) {
        JsonNode value = root.get(fieldName);
        if (value == null || !value.isString()) {
            throw new InvalidRoomMessageException("弹幕字段缺失或类型无效：" + fieldName);
        }
        return value.asString();
    }

    /** 检查当前生产者使用的标准小写 UUID v4。 */
    private UUID parseCanonicalUuidV4(String value) {
        UUID parsed = UUID.fromString(value);
        if (!parsed.toString().equals(value) || parsed.version() != 4 || parsed.variant() != 2) {
            throw new IllegalArgumentException("UUID 格式无效");
        }
        return parsed;
    }

    /** 拒绝非正数、溢出以及 +1、01 等非规范形式。 */
    private long parsePositiveLong(String value) {
        long parsed = Long.parseLong(value);
        if (parsed <= 0 || !Long.toString(parsed).equals(value)) {
            throw new IllegalArgumentException("数字格式无效");
        }
        return parsed;
    }
}
