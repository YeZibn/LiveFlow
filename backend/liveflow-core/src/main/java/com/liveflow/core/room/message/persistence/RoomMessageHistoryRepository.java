package com.liveflow.core.room.message.persistence;

import com.liveflow.core.room.message.model.RoomMessage;

/** 房间弹幕历史仓储，不依赖具体数据库实现。 */
public interface RoomMessageHistoryRepository {
    /**
     * 保存一条弹幕；两个已知唯一键冲突均保留原记录，不比较内容。
     * 其他数据库异常必须向上抛出，不能当作重复处理。
     * @param roomMessage 待保存的弹幕
     * @return 已插入或因指定唯一键重复而跳过
     */
    SaveResult save(RoomMessage roomMessage);

    /** 历史写入结果；两种重复均不新增或覆盖记录。 */
    enum SaveResult {
        /** 插入一条新记录。 */
        INSERTED,
        /** 消息 ID 已存在。 */
        DUPLICATE_MESSAGE,
        /** 同一房间的序号已存在，即使消息 ID 不同也跳过。 */
        DUPLICATE_SEQUENCE
    }
}
