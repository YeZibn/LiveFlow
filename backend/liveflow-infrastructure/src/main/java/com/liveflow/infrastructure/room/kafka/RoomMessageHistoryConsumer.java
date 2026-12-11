package com.liveflow.infrastructure.room.kafka;

import com.liveflow.core.room.message.model.RoomMessage;
import com.liveflow.core.room.message.persistence.RoomMessageHistoryRepository;
import com.liveflow.core.room.message.persistence.RoomMessageHistoryRepository.SaveResult;
import java.util.Objects;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/** 历史消费组：有效弹幕写入 MySQL，按规则处理重复记录与坏消息。 */
@Component
@Profile("mysql & kafka")
public class RoomMessageHistoryConsumer {
    private static final Logger LOGGER = LoggerFactory.getLogger(RoomMessageHistoryConsumer.class);
    private final RoomMessageKafkaDecoder roomMessageKafkaDecoder;
    private final RoomMessageHistoryRepository roomMessageHistoryRepository;

    /** @param roomMessageKafkaDecoder 弹幕消息解析器 @param roomMessageHistoryRepository 历史仓储 */
    public RoomMessageHistoryConsumer(RoomMessageKafkaDecoder roomMessageKafkaDecoder,
            RoomMessageHistoryRepository roomMessageHistoryRepository) {
        this.roomMessageKafkaDecoder = Objects.requireNonNull(roomMessageKafkaDecoder, "弹幕 Kafka 解析器不能为空");
        this.roomMessageHistoryRepository = Objects.requireNonNull(roomMessageHistoryRepository, "弹幕历史仓储不能为空");
    }

    /**
     * 处理一条记录：坏消息记录后确认；有效消息在数据库事务完成后确认。
     * 数据库等未处理异常由专用容器重试两次，耗尽后按约定记录并跳过。
     * @param consumerRecord Kafka 原始记录
     * @param acknowledgment 手动位点确认对象，仅在监听线程调用
     */
    @KafkaListener(topics = "${liveflow.room.message.kafka.accepted-topic}",
            groupId = "${liveflow.room.message.kafka.history-group-id}",
            containerFactory = "roomMessageHistoryKafkaListenerContainerFactory",
            properties = {"enable.auto.commit=false", "auto.offset.reset=earliest"})
    public void consume(ConsumerRecord<String, String> consumerRecord, Acknowledgment acknowledgment) {
        RoomMessage roomMessage;
        try {
            roomMessage = roomMessageKafkaDecoder.decode(consumerRecord.value());
        } catch (InvalidRoomMessageException failure) {
            // 不输出原始正文；当前不建死信，确认后此消息不会进入历史表。
            LOGGER.warn("跳过无效历史弹幕：topic={}, partition={}, offset={}, reason={}",
                    consumerRecord.topic(), consumerRecord.partition(), consumerRecord.offset(), failure.getMessage());
            acknowledgment.acknowledge();
            return;
        }

        // 经 Spring 代理调用仓储：独立数据库事务完成后才返回；异常不在此处吞掉。
        SaveResult saveResult = roomMessageHistoryRepository.save(roomMessage);
        if (saveResult == SaveResult.DUPLICATE_SEQUENCE) {
            LOGGER.warn("历史弹幕房间序号重复，已跳过：roomId={}, roomSeq={}, messageId={}",
                    roomMessage.roomId(), roomMessage.roomSeq(), roomMessage.messageId());
        }
        // 已插入、消息 ID 重复、房间序号重复均按约定视为处理完成。
        acknowledgment.acknowledge();
    }
}
