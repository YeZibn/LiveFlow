package com.liveflow.core.room.message.sequence;

import java.util.UUID;

/** 房间弹幕序号生成器；序号表示房间内排序位置，允许存在缺口。 */
public interface RoomSequenceGenerator {
    /**
     * 原子申请房间的下一个序号，不同房间分别维护计数器。
     * @param roomId 房间标识
     * @return 新分配的正数序号
     * @throws com.liveflow.core.room.message.exception.RoomMessageSequenceStorageException 存储故障或结果未知
     */
    long nextSequence(UUID roomId);
}
