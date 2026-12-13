package com.liveflow.api.room.kafka.consumer;

import com.liveflow.api.room.kafka.decoder.DecodedBatch;
import com.liveflow.api.room.kafka.decoder.RoomMessageBatchDecoder;
import com.liveflow.core.room.history.exception.HistorySaveException;
import com.liveflow.core.room.history.service.RoomMessageHistoryService;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/** 历史存储入口。批量写入和失败降级由历史服务负责，监听器只处理消息与位点。 */
@Component
@Profile("mysql & kafka")
public class RoomMessageHistoryConsumer {
    /** 两个消费组共用的批次校验与解码逻辑。 */
    private final RoomMessageBatchDecoder roomMessageBatchDecoder;
    /** 在确认消费位点前完成历史持久化。 */
    private final RoomMessageHistoryService roomMessageHistoryService;

    /**
     * @param roomMessageBatchDecoder 解析原始批次并过滤坏消息
     * @param roomMessageHistoryService 处理有效弹幕的核心业务服务
     */
    public RoomMessageHistoryConsumer(RoomMessageBatchDecoder roomMessageBatchDecoder, RoomMessageHistoryService roomMessageHistoryService) {
        this.roomMessageBatchDecoder = roomMessageBatchDecoder;
        this.roomMessageHistoryService = roomMessageHistoryService;
    }

    /**
     * 保存成功后才主动确认本批。整批都无效时服务直接返回，允许推进位点。
     * 若某条记录保存失败，按有效列表中的下标还原原始记录，保留容器逐条重试的行为。
     *
     * @param records 按消费顺序排列的 Kafka 记录
     * @param acknowledgment 当前监听线程的手动确认对象
     * @throws BatchListenerFailedException 单条写入失败，由历史组容器重试并处理后续记录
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
        DecodedBatch batch = roomMessageBatchDecoder.decodeBatch(records);
        try {
            roomMessageHistoryService.save(batch.messages());
        } catch (HistorySaveException failure) {
            throw new BatchListenerFailedException(
                    "历史弹幕写入失败", failure, batch.recordAt(failure.failedIndex()));
        }
        acknowledgment.acknowledge();
    }
}
