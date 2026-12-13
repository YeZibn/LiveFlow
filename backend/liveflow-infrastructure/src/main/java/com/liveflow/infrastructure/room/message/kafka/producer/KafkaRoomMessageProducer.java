package com.liveflow.infrastructure.room.message.kafka.producer;

import com.liveflow.core.room.message.codec.RoomMessageCodec;
import com.liveflow.core.room.message.exception.RoomMessagePublishException;
import com.liveflow.core.room.message.model.RoomMessage;
import com.liveflow.core.room.message.producer.RoomMessageProducer;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/** 使用 Spring Kafka 向 accepted 主题发布弹幕。 */
@Component
@Profile("kafka")
public class KafkaRoomMessageProducer implements RoomMessageProducer {
    /** 向 Kafka 提交消息并获取异步确认。 */
    private final KafkaTemplate<String, String> kafkaTemplate;
    /** 负责业务消息和传输载荷之间的转换。 */
    private final RoomMessageCodec roomMessageCodec;
    /** 广播组和历史组独立消费的受理主题。 */
    private final String acceptedTopic;

    /**
     * @param kafkaTemplate Spring Boot 装配的 Kafka 生产者模板
     * @param roomMessageCodec 生产和消费共用的弹幕编解码器
     * @param acceptedTopic 已创建的弹幕主题名称
     */
    public KafkaRoomMessageProducer(KafkaTemplate<String, String> kafkaTemplate, RoomMessageCodec roomMessageCodec,
            @Value("${liveflow.room.message.kafka.accepted-topic}") String acceptedTopic) {
        this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "Kafka 模板不能为空");
        this.roomMessageCodec = Objects.requireNonNull(roomMessageCodec, "弹幕编解码器不能为空");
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
            roomId = roomMessage.roomId().toString();
            payload = roomMessageCodec.encode(roomMessage);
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
}
