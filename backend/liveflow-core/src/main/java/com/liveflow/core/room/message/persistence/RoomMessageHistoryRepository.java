package com.liveflow.core.room.message.persistence;

import com.liveflow.core.room.message.model.RoomMessage;
import java.util.List;

/** 房间弹幕的历史存储。 */
public interface RoomMessageHistoryRepository {
    /**
     * 按输入顺序批量保存弹幕，空列表无需访问数据库。
     * 消息 ID 或同一房间的序号重复时保留先写入的记录，不覆盖原文。
     * 其他写入错误交给消费端处理，调用方不能提前确认 Kafka 位点。
     *
     * @param messages 已解析并通过校验的弹幕
     */
    void saveBatch(List<RoomMessage> messages);
}
