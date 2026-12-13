package com.liveflow.infrastructure.room.kafka.consumer;

import com.liveflow.core.room.broadcast.RoomBroadcastMessage;
import com.liveflow.core.room.broadcast.RoomBroadcastPublisher;
import com.liveflow.core.room.message.model.RoomMessage;
import com.liveflow.infrastructure.room.kafka.codec.InvalidRoomMessageException;
import com.liveflow.infrastructure.room.kafka.codec.RoomMessageCodec;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * 实时广播组优先保证时效性。每批先提交 Kafka 位点，再向房间频道发布一次。
 *
 * <p>提交成功后若应用退出或 Redis 不可用，尚未发出的弹幕不会由本组补发。
 * 历史组使用独立的消费位点，仍然在写入 MySQL 后确认。
 */
@Component
@Profile("redis & kafka")
public class RoomMessageBroadcastConsumer {

    /** 只记录 Kafka 消息元信息和错误原因，不记录弹幕正文。 */
    private static final Logger LOGGER =
            LoggerFactory.getLogger(RoomMessageBroadcastConsumer.class);

    /** 解析并校验 Kafka 弹幕消息。 */
    private final RoomMessageCodec codec;

    /** 使用 Redis Pipeline 发布房间消息。 */
    private final RoomBroadcastPublisher broadcastPublisher;

    /**
     * 创建房间弹幕广播消费组。
     *
     * @param codec Kafka 弹幕消息解析器
     * @param broadcastPublisher Redis 房间广播发布器
     */
    public RoomMessageBroadcastConsumer(
            RoomMessageCodec codec,
            RoomBroadcastPublisher broadcastPublisher
    ) {
        this.codec = Objects.requireNonNull(
                codec,
                "Kafka 弹幕解析器不能为空"
        );

        this.broadcastPublisher = Objects.requireNonNull(
                broadcastPublisher,
                "Redis 房间广播发布器不能为空"
        );
    }

    /**
     * 在 Kafka 监听线程同步提交本批各分区的下一消费位置。
     *
     * <p>直接使用客户端提交，避免容器在再平衡期间延后确认。提交抛异常时立即退出，
     * 不解析、不发布。若未提交的消息在重启后再次拉取，此前也没有对它们执行广播。
     *
     * @param records 本次 poll 返回的完整批次，包含各分区的下一位点
     * @param consumer 当前监听线程持有的 Kafka 消费者，不交给其他线程使用
     * @throws org.apache.kafka.common.KafkaException Kafka 无法确认位点提交
     */
    @KafkaListener(
            topics = "${liveflow.room.message.kafka.accepted-topic}",
            groupId = "${liveflow.room.message.kafka.broadcast.group-id}",
            containerFactory = "roomMessageBroadcastKafkaListenerContainerFactory",
            properties = {
                    "enable.auto.commit=false",
                    "auto.offset.reset=${liveflow.room.message.kafka.broadcast.auto-offset-reset}",
                    "max.poll.records=${liveflow.room.message.kafka.broadcast.max-poll-records}"
            }
    )
    public void consume(ConsumerRecords<String, String> records, Consumer<String, String> consumer) {
        // 只提交本批涉及的分区。同步调用返回前不能执行任何 Redis 发布命令。
        consumer.commitSync(records.nextOffsets());

        List<RoomBroadcastMessage> messages = new ArrayList<>(records.count());
        for (ConsumerRecord<String, String> record : records) {
            try {
                // 按已校验的房间 ID 路由，正文使用原始 JSON，避免重新编码或丢失扩展字段。
                RoomMessage message = codec.decode(record.value());
                messages.add(new RoomBroadcastMessage(message.roomId(), record.value()));
            } catch (InvalidRoomMessageException failure) {
                // 坏消息的位点也已提交，跳过本条，继续处理同批其他弹幕。
                LOGGER.warn("跳过无效广播弹幕，topic={}, partition={}, offset={}, reason={}",
                        record.topic(), record.partition(), record.offset(), failure.getMessage());
            }
        }

        if (messages.isEmpty()) {
            return;
        }

        try {
            broadcastPublisher.publishBatch(messages);
        } catch (RuntimeException failure) {
            // Pipeline 可能只执行了部分命令。重发整批会让已收到弹幕的观众看到重复内容。
            // 位点已经提交，记录一次故障后直接返回，让监听线程继续拉取下一批。
            LOGGER.error("广播位点已提交，Redis 发布失败，本批不重试，消息数={}，异常类型={}",
                    messages.size(), failure.getClass().getSimpleName());
        }
    }
}
