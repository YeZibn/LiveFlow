package com.liveflow.core.room.history.persistence;

import com.liveflow.core.room.message.model.RoomMessage;
import java.util.List;

/** 房间弹幕的历史存储。 */
public interface RoomMessageHistoryRepository {
    /**
     * 按输入顺序批量保存弹幕，空列表无需访问数据库。
     * 消息 ID 或同一房间的序号重复时保留先写入的记录，不覆盖原文。
     * 其他存储故障交给历史业务处理。
     *
     * @param messages 已解析并通过校验的弹幕
     * @throws com.liveflow.core.room.history.exception.HistoryStorageException 无法确认操作成功
     */
    void saveBatch(List<RoomMessage> messages);
}
