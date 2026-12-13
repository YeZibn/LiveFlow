package com.liveflow.api.room.kafka.consumer;

import com.liveflow.api.room.kafka.decoder.DecodedBatch;
import com.liveflow.api.room.kafka.decoder.RoomMessageBatchDecoder;
import com.liveflow.core.room.broadcast.service.RoomBroadcastService;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** 实时广播入口。位点先行，处理期间宕机可能丢失本批弹幕，历史消费组不受影响。 */
@Component
@Profile("redis & kafka")
public class RoomMessageBroadcastConsumer {
    /** 两个消费组共用的批次校验与解码逻辑。 */
    private final RoomMessageBatchDecoder roomMessageBatchDecoder;
    /** 提交位点后执行实时分发。 */
    private final RoomBroadcastService roomBroadcastService;

    /**
     * @param roomMessageBatchDecoder 解析原始批次并过滤坏消息
     * @param roomBroadcastService 处理有效弹幕的核心业务服务
     */
    public RoomMessageBroadcastConsumer(RoomMessageBatchDecoder roomMessageBatchDecoder, RoomBroadcastService roomBroadcastService) {
        this.roomMessageBatchDecoder = roomMessageBatchDecoder;
        this.roomBroadcastService = roomBroadcastService;
    }

    /**
     * 在监听线程同步提交所有分区的下一位点，提交失败时直接退出，不执行广播。
     * 已提交的弹幕即使发布失败也不会由广播业务重新发送。
     *
     * @param records 本次拉取的完整批次
     * @param consumer 当前监听线程的消费者，不传入业务层
     * @throws org.apache.kafka.common.KafkaException 位点提交未获确认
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
        consumer.commitSync(records.nextOffsets());
        DecodedBatch batch = roomMessageBatchDecoder.decodeBatch(records);
        roomBroadcastService.broadcast(batch.broadcastMessages());
    }
}
