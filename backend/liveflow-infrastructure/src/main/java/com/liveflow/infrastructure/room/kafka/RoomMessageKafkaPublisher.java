package com.liveflow.infrastructure.room.kafka;

import com.liveflow.core.room.message.exception.RoomMessagePublishException;
import com.liveflow.core.room.message.model.RoomMessage;
import com.liveflow.core.room.message.persistence.RoomMessagePublisher;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/** 使用 Spring Kafka 向 accepted 主题发布弹幕。 */
@Component
@Profile("kafka")
public class RoomMessageKafkaPublisher implements RoomMessagePublisher {
    private static final int SCHEMA_VERSION = 1;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JsonMapper jsonMapper;
    private final String acceptedTopic;

    /**
     * @param kafkaTemplate Spring Boot 装配的 Kafka 生产者模板
     * @param jsonMapper 应用配置的 JSON 映射器
     * @param acceptedTopic 已创建的弹幕主题名称
     */
    public RoomMessageKafkaPublisher(KafkaTemplate<String, String> kafkaTemplate, JsonMapper jsonMapper,
            @Value("${liveflow.room.message.kafka.accepted-topic}") String acceptedTopic) {
        this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "Kafka 模板不能为空");
        this.jsonMapper = Objects.requireNonNull(jsonMapper, "JSON 映射器不能为空");
        if (acceptedTopic == null || acceptedTopic.isBlank()) {
            throw new IllegalArgumentException("弹幕 Kafka 主题不能为空");
        }
        this.acceptedTopic = acceptedTopic;
    }

    /**
     * 将弹幕编码为版本化 JSON，并使用 roomId 作为 Kafka 记录键。
     *
     * <p>在分区数与路由策略不变时，同房间消息路由到同一分区；Kafka 日志顺序仍可能不同于 Redis 发号顺序。
     * 正常完成表示 Broker 按 Producer 配置确认；不表示消息已消费、广播或落库。</p>
     * @param roomMessage 已校验且已分配序号的弹幕
     * @return 确认完成的 Future；未知或未发送的结果异常完成
     */
    @Override
    public CompletableFuture<Void> publish(RoomMessage roomMessage) {
        Objects.requireNonNull(roomMessage, "弹幕不能为空");
        String roomId;
        String payload;
        try {
            // 数字标识以十进制字符串编码，避免 JavaScript 大整数精度损失。
            roomId = roomMessage.roomId().toString();
            KafkaMessage kafkaMessage = new KafkaMessage(SCHEMA_VERSION, roomMessage.messageId().toString(), roomId,
                    Long.toString(roomMessage.roomSeq()), Long.toString(roomMessage.senderId()),
                    roomMessage.content(), roomMessage.createdAt().toString());
            payload = jsonMapper.writeValueAsString(kafkaMessage);
        } catch (RuntimeException failure) {
            // 尚未调用 KafkaTemplate.send，可以确认此处没有发出本次消息。
            return CompletableFuture.failedFuture(new RoomMessagePublishException(
                    RoomMessagePublishException.Code.NOT_SENT, "弹幕消息编码失败", failure));
        }

        try {
            // send 在等待元数据或发送缓冲区时可能阻塞，并非任何情况下都立即返回。
            return kafkaTemplate.send(acceptedTopic, roomId, payload).handle((result, failure) -> {
                if (failure != null) {
                    // Broker 可能已写入但确认丢失；保守报告未知，不自动重发新消息。
                    throw new CompletionException(new RoomMessagePublishException(
                            RoomMessagePublishException.Code.UNKNOWN, "无法确认弹幕投递结果", failure));
                }
                return null;
            });
        } catch (RuntimeException failure) {
            // 进入发送调用后不假定消息一定未发出，保守报告未知。
            return CompletableFuture.failedFuture(new RoomMessagePublishException(
                    RoomMessagePublishException.Code.UNKNOWN, "无法确认弹幕投递结果", failure));
        }
    }

    /** Kafka JSON 格式；版本和字符串类型与内部 RoomMessage 模型解耦。 */
    private record KafkaMessage(int schemaVersion, String messageId, String roomId, String roomSeq,
            String senderId, String content, String createdAt) {}
}
