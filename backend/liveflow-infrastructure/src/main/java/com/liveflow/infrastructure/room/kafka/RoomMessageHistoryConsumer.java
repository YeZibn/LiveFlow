package com.liveflow.infrastructure.room.kafka;

import com.liveflow.core.room.message.model.RoomMessage;
import com.liveflow.core.room.message.persistence.RoomMessageHistoryRepository;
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
    private final RoomMessageKafkaDecoder roomMessageKafkaDecoder;
    private final RoomMessageHistoryRepository roomMessageHistoryRepository;

    /**
     * @param roomMessageKafkaDecoder 弹幕消息解析器
     * @param roomMessageHistoryRepository 历史仓储
     */
    public RoomMessageHistoryConsumer(RoomMessageKafkaDecoder roomMessageKafkaDecoder,
            RoomMessageHistoryRepository roomMessageHistoryRepository) {
        this.roomMessageKafkaDecoder = Objects.requireNonNull(roomMessageKafkaDecoder, "弹幕 Kafka 解析器不能为空");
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
        List<RoomMessage> messages = new ArrayList<>(records.size());
        // 过滤后下标会变化，保留对应的原始记录，便于精确报告失败位点。
        List<ConsumerRecord<String, String>> validRecords = new ArrayList<>(records.size());
        for (ConsumerRecord<String, String> record : records) {
            try {
                messages.add(roomMessageKafkaDecoder.decode(record.value()));
                validRecords.add(record);
            } catch (InvalidRoomMessageException failure) {
                LOGGER.warn("跳过无效历史弹幕：topic={}, partition={}, offset={}, reason={}",
                        record.topic(), record.partition(), record.offset(), failure.getMessage());
            }
        }

        if (!messages.isEmpty()) {
            try {
                roomMessageHistoryRepository.saveBatch(messages);
            } catch (RuntimeException failure) {
                // 唯一键冲突已由 SQL 处理。其他错误不能直接按整批跳过。
                if (messages.size() == 1) {
                    throw new BatchListenerFailedException("历史弹幕写入失败", failure, validRecords.getFirst());
                }
                LOGGER.warn("历史批量写入失败，按原顺序逐条定位，数量={}，异常类型={}",
                        messages.size(), failure.getClass().getSimpleName());
                saveIndividually(messages, validRecords);
            }
        }
        acknowledgment.acknowledge();
    }

    /**
     * 仅在批量写入出错时执行。定位到第一条失败记录就停止，后面的记录由容器重新投递。
     * 此前已写入的记录即使再次投递，也会被数据库唯一索引去重。
     *
     * @param messages 已通过解析的弹幕
     * @param validRecords 与弹幕按下标一一对应的 Kafka 记录
     */
    private void saveIndividually(List<RoomMessage> messages, List<ConsumerRecord<String, String>> validRecords) {
        for (int index = 0; index < messages.size(); index++) {
            try {
                roomMessageHistoryRepository.saveBatch(List.of(messages.get(index)));
            } catch (RuntimeException failure) {
                throw new BatchListenerFailedException("历史弹幕写入失败", failure, validRecords.get(index));
            }
        }
    }
}
