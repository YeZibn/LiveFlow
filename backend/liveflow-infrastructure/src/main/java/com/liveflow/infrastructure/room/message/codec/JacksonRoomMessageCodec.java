package com.liveflow.infrastructure.room.message.codec;

import com.liveflow.core.room.message.codec.RoomMessageCodec;
import com.liveflow.core.room.message.exception.InvalidRoomMessageException;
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

/** 生产者与两个消费组共用的弹幕协议。编码和校验共用版本号，广播保留原始 JSON。 */
@Component
@Profile("kafka")
public class JacksonRoomMessageCodec implements RoomMessageCodec {
    /** 当前支持的消息协议版本。 */
    private static final int SCHEMA_VERSION = 1;
    /** 复用应用配置的 JSON 映射器，保持协议字段编码一致。 */
    private final JsonMapper jsonMapper;
    /** 复用严格解析配置，拒绝重复字段与尾随内容。 */
    private final ObjectReader objectReader;

    /** @param jsonMapper 应用的 JSON 映射器 */
    public JacksonRoomMessageCodec(JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
        // 避免重复字段或尾随内容使不同读取方对消息产生不同理解。
        this.objectReader = jsonMapper.readerFor(JsonNode.class)
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    }

    /**
     * 将业务对象转换为版本化的 Kafka JSON。
     * 房间序号和用户 ID 用十进制字符串传输，避免客户端解析大整数时丢失精度。
     *
     * @param message 已经分配房间序号的弹幕
     * @return 可直接写入 Kafka，并由广播组原样转发的文本
     * @throws JacksonException 序列化失败，此时生产者尚未调用发送接口
     */
    @Override
    public String encode(RoomMessage message) {
        KafkaMessage event = new KafkaMessage(
                SCHEMA_VERSION, message.messageId().toString(), message.roomId().toString(),
                Long.toString(message.roomSeq()), Long.toString(message.senderId()),
                message.content(), message.createdAt().toString());
        return jsonMapper.writeValueAsString(event);
    }

    /**
     * 解析并检查必需字段，不重新申请序号或检查房间。
     * @param payload Kafka JSON 字符串
     * @return 已通过字段校验、可供历史存储或广播路由使用的弹幕
     * @throws InvalidRoomMessageException 消息格式或版本不符合当前契约
     */
    @Override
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
                || version.intValue() != SCHEMA_VERSION) {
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

    /**
     * Kafka JSON 格式；版本和字符串类型与内部 RoomMessage 模型解耦。
     * @param schemaVersion 消息声明的协议版本
     * @param messageId 弹幕唯一标识，用于识别重复投递
     * @param roomId 对外房间标识，用于跨实例定位同一房间
     * @param roomSeq 房间内的弹幕序号
     * @param senderId 由已认证身份确定的发送者账号
     * @param content 单条弹幕正文
     * @param createdAt 业务创建时间
     */
    private record KafkaMessage(int schemaVersion, String messageId, String roomId, String roomSeq,
            String senderId, String content, String createdAt) {}
}
