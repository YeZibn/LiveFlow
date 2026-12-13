package com.liveflow.infrastructure.room.kafka.consumer;

import com.liveflow.core.room.message.model.RoomMessage;
import com.liveflow.core.room.message.persistence.RoomMessageHistoryRepository;
import com.liveflow.infrastructure.room.kafka.codec.InvalidRoomMessageException;
import com.liveflow.infrastructure.room.kafka.codec.RoomMessageCodec;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/** 历史消费组：有效弹幕写入 MySQL，按规则处理重复记录与坏消息。 */
@Component
@Profile("mysql & kafka")
public class RoomMessageHistoryConsumer {
    private static final Logger LOGGER = LoggerFactory.getLogger(RoomMessageHistoryConsumer.class);
    private final RoomMessageCodec codec;
    private final RoomMessageHistoryRepository roomMessageHistoryRepository;

    /**
     * @param codec 弹幕消息解析器
     * @param roomMessageHistoryRepository 历史仓储
     */
    public RoomMessageHistoryConsumer(RoomMessageCodec codec,
            RoomMessageHistoryRepository roomMessageHistoryRepository) {
        this.codec = Objects.requireNonNull(codec, "弹幕 Kafka 解析器不能为空");
        this.roomMessageHistoryRepository = Objects.requireNonNull(roomMessageHistoryRepository, "弹幕历史仓储不能为空");
    }

    /**
     * 按拉取顺序过滤坏消息，有效弹幕一次写入 MySQL。整批无效时也要确认位点，
     * 避免反复消费同一批坏消息。数据库写入失败时由容器处理，不能提前确认。
     *
     * @param records 本次拉取的原始记录，包含可能无法解析的消息
     * @param acknowledgment 仅在当前监听线程上使用的位点确认对象
     */
    @KafkaListener(
            topics = "${liveflow.room.message.kafka.accepted-topic}",
            groupId = "${liveflow.room.message.kafka.history-group-id}",
            containerFactory = "roomMessageHistoryKafkaListenerContainerFactory",
            properties = {
                    "enable.auto.commit=false",
                    "auto.offset.reset=earliest",
                    "max.poll.records=${liveflow.room.message.kafka.history-max-poll-records:100}"
            }
    )
    public void consume(List<ConsumerRecord<String, String>> records, Acknowledgment acknowledgment) {
        List<DecodedMessage> validMessages = new ArrayList<>(records.size());
        for (ConsumerRecord<String, String> record : records) {
            try {
                RoomMessage message = codec.decode(record.value());
                validMessages.add(new DecodedMessage(record, message));
            } catch (InvalidRoomMessageException failure) {
                LOGGER.warn("跳过无效历史弹幕：topic={}, partition={}, offset={}, reason={}",
                        record.topic(), record.partition(), record.offset(), failure.getMessage());
            }
        }

        if (!validMessages.isEmpty()) {
            // 仓储只接收业务弹幕，Kafka 位点由消费组保留。
            List<RoomMessage> messages = new ArrayList<>(validMessages.size());
            for (DecodedMessage validMessage : validMessages) {
                messages.add(validMessage.message());
            }
            try {
                roomMessageHistoryRepository.saveBatch(messages);
            } catch (RuntimeException failure) {
                // 唯一键冲突已由 SQL 处理。其他错误不能直接按整批跳过。
                if (validMessages.size() == 1) {
                    throw new BatchListenerFailedException("历史弹幕写入失败", failure, validMessages.getFirst().record());
                }
                LOGGER.warn("历史批量写入失败，按原顺序逐条定位，数量={}，异常类型={}",
                        messages.size(), failure.getClass().getSimpleName());
                saveIndividually(validMessages);
            }
        }
        acknowledgment.acknowledge();
    }

    /**
     * 仅在批量写入出错时执行。定位到第一条失败记录就停止，后面的记录由容器重新投递。
     * 此前已写入的记录即使再次投递，也会被数据库唯一索引去重。
     *
     * @param validMessages 已通过校验的弹幕及各自对应的原始记录
     */
    private void saveIndividually(List<DecodedMessage> validMessages) {
        for (DecodedMessage validMessage : validMessages) {
            try {
                roomMessageHistoryRepository.saveBatch(List.of(validMessage.message()));
            } catch (RuntimeException failure) {
                throw new BatchListenerFailedException("历史弹幕写入失败", failure, validMessage.record());
            }
        }
    }

    /**
     * 解析时绑定原始记录，避免过滤坏消息后用列表下标推算错误的消费位点。
     *
     * @param record 用于报告失败分区和位点的原始记录
     * @param message 交给历史仓储的业务弹幕
     */
    private record DecodedMessage(ConsumerRecord<String, String> record, RoomMessage message) {}
}
