package com.liveflow.api.room.kafka.decoder;

import com.liveflow.core.room.message.codec.RoomMessageCodec;
import com.liveflow.core.room.message.exception.InvalidRoomMessageException;
import com.liveflow.core.room.message.model.RoomMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/** 两个 Kafka 消费组共用的批次解析入口，不参与位点提交或失败重试。 */
@Component
@Profile("kafka")
public class RoomMessageBatchDecoder {
    /** 记录故障和定位信息，避免输出凭证及消息正文。 */
    private static final Logger log = LoggerFactory.getLogger(RoomMessageBatchDecoder.class);
    /** 负责业务消息和传输载荷之间的转换。 */
    private final RoomMessageCodec roomMessageCodec;

    /** @param roomMessageCodec 与生产者共享的单条弹幕编解码契约 */
    public RoomMessageBatchDecoder(RoomMessageCodec roomMessageCodec) {
        this.roomMessageCodec = roomMessageCodec;
    }

    /**
     * 仅过滤协议明确判定无效的消息。保留其余记录的原始顺序，
     * 日志中只记录定位坏消息所需的元信息和校验原因。
     *
     * @param records 当前监听线程收到的原始批次
     * @return 有效消息及对应记录，全部无效时返回空批次
     */
    public DecodedBatch decodeBatch(Iterable<ConsumerRecord<String, String>> records) {
        DecodedBatch batch = new DecodedBatch();
        for (ConsumerRecord<String, String> record : records) {
            try {
                RoomMessage message = roomMessageCodec.decode(record.value());
                batch.add(record, message);
            } catch (InvalidRoomMessageException failure) {
                log.warn("跳过无效弹幕，topic={}, partition={}, offset={}, reason={}",
                        record.topic(), record.partition(), record.offset(), failure.getMessage());
            }
        }
        return batch;
    }
}
