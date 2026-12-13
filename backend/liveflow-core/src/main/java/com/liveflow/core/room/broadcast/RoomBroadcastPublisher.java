package com.liveflow.core.room.broadcast;

import java.util.List;

/**
 * 将已经通过校验的弹幕发布给订阅对应房间的实例。
 * 发布端只确认广播操作完成，不等待每个观众收到弹幕。
 */
public interface RoomBroadcastPublisher {

    /**
     * 按输入顺序发布一批弹幕，空批次直接返回。
     * 发布失败时向调用方抛出异常，由调用方决定是否重试。
     * 部分消息可能已发布，重试时允许出现重复广播。
     *
     * @param messages 各自携带目标房间和原始消息正文的弹幕
     */
    void publishBatch(List<RoomBroadcastMessage> messages);
}
