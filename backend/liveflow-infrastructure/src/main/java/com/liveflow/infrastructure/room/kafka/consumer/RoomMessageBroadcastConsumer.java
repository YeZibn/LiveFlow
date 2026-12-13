package com.liveflow.infrastructure.room.kafka.consumer;

import com.liveflow.core.room.broadcast.RoomBroadcastMessage;
import com.liveflow.core.room.broadcast.RoomBroadcastPublisher;
import com.liveflow.core.room.message.model.RoomMessage;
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
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * 房间弹幕广播消费组。
 *
 * <p>从 Kafka 批量读取弹幕，将有效消息发布到对应的 Redis 房间频道。
 *
 * <p>Kafka 每次返回多少条消息，就立即处理多少条，
 * 不额外等待批次凑满。
 *
 * <p>所有有效消息的 Redis 发布命令确认完成后，
 * 才由消费方法确认本批 Kafka 位点。
 *
 * <p>广播消费组与历史消费组相互独立。
 * 本类负责实时广播，不负责将弹幕保存到 MySQL。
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
     * 批量消费 Kafka 弹幕，并发布到 Redis 房间频道。
     *
     * <p>处理顺序：
     * <ol>
     *     <li>逐条解析和校验 Kafka 消息；</li>
     *     <li>记录并跳过格式无效的消息；</li>
     *     <li>将有效消息放入同一个 Redis Pipeline；</li>
     *     <li>Pipeline 确认成功后，确认本批 Kafka 位点。</li>
     * </ol>
     *
     * <p>对于有效消息，Redis 发布内容沿用已经通过校验的 Kafka 原始 JSON。
     * 房间 ID 从解析后的消息中取得。
     *
     * <p>如果整批都是无效消息，不执行 Redis 命令，
     * 直接确认本批位点。
     *
     * <p>如果 Redis 发布失败或结果无法确认，异常向外传播，
     * 由广播组监听容器按配置重试或跳过该批次。
     *
     * @param records Kafka 本次返回的消息批次
     * @param acknowledgment 手动确认 Kafka 位点的对象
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
    public void consume(
            List<ConsumerRecord<String, String>> records,
            Acknowledgment acknowledgment
    ) {
        /*
         * 预分配 Kafka 批次大小。
         * 无效消息会被跳过，因此待发布列表可能更小。
         */
        List<RoomBroadcastMessage> messages =
                new ArrayList<>(records.size());

        for (ConsumerRecord<String, String> record : records) {
            RoomMessage roomMessage;

            try {
                /*
                 * 复用项目已有的 Kafka 消息解析器。
                 * 目标房间 ID 从校验后的消息中取得。
                 */
                roomMessage = codec.decode(record.value());

            } catch (InvalidRoomMessageException failure) {
                /*
                 * 坏消息记录 Kafka 定位信息和错误原因，
                 * 不输出原始消息正文。
                 */
                LOGGER.warn(
                        "跳过无效广播弹幕：topic={}, partition={}, offset={}, reason={}",
                        record.topic(),
                        record.partition(),
                        record.offset(),
                        failure.getMessage()
                );

                continue;
            }

            /*
             * Redis 消息沿用通过校验的 Kafka 原始 JSON，
             * 避免在广播组再次转换消息字段。
             */
            messages.add(
                    new RoomBroadcastMessage(
                            roomMessage.roomId(),
                            record.value()
                    )
            );
        }

        /*
         * 空列表会由发布器直接返回，不访问 Redis。
         * 发布失败时异常向外传播，不执行后面的主动确认。
         */
        broadcastPublisher.publishBatch(messages);

        /*
         * 所有有效消息发布成功后，
         * 在 Kafka 监听线程确认本批位点。
         */
        acknowledgment.acknowledge();
    }
}
