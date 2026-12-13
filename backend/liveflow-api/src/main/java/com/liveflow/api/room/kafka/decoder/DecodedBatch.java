package com.liveflow.api.room.kafka.decoder;

import com.liveflow.core.room.broadcast.model.RoomBroadcastMessage;
import com.liveflow.core.room.message.model.RoomMessage;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * 一次拉取中成功解码的记录。每条业务弹幕和原始记录保存在同一个条目中，
 * 避免过滤坏消息后按原批次下标定位到错误的分区或位点。
 */
public final class DecodedBatch {
    /** 仅保留成功解码的记录，顺序与输入批次一致。 */
    private final List<Entry> entries = new ArrayList<>();

    /** 仅由解码器按消费顺序追加，两个消费者只能读取本批结果。 */
    void add(ConsumerRecord<String, String> record, RoomMessage message) {
        entries.add(new Entry(record, message));
    }

    /** @return 历史业务需要的弹幕列表，不向 Core 传递 Kafka 类型 */
    public List<RoomMessage> messages() {
        List<RoomMessage> messages = new ArrayList<>(entries.size());
        for (Entry entry : entries) {
            messages.add(entry.message());
        }
        return messages;
    }

    /**
     * 根据有效消息的下标还原失败记录，交给监听容器处理。
     *
     * @param index 历史业务报告的下标，从零开始
     * @return 与该弹幕对应的原始记录
     */
    public ConsumerRecord<String, String> recordAt(int index) {
        return entries.get(index).record();
    }

    /**
     * @return 用已校验的房间 ID 路由，复用原始 JSON，保留扩展字段并避免再次序列化
     */
    public List<RoomBroadcastMessage> broadcastMessages() {
        List<RoomBroadcastMessage> messages = new ArrayList<>(entries.size());
        for (Entry entry : entries) {
            messages.add(new RoomBroadcastMessage(entry.message().roomId(), entry.record().value()));
        }
        return messages;
    }

    /**
     * 保留解码结果和原始 Kafka 记录的对应关系，过滤坏消息后仍能定位来源。
     * @param record 对应的原始 Kafka 记录
     * @param message 解码后的弹幕
     */
    private record Entry(ConsumerRecord<String, String> record, RoomMessage message) {}
}
