package com.liveflow.core.room.message.codec;

import com.liveflow.core.room.message.exception.InvalidRoomMessageException;
import com.liveflow.core.room.message.model.RoomMessage;

/** 弹幕生产端和消费端共享的传输契约。具体字段编码和协议版本由实现维护。 */
public interface RoomMessageCodec {
    /**
     * 将已分配标识和房间序号的弹幕转换为可投递的文本。
     *
     * @param message 已通过发送校验的弹幕
     * @return 生产者发出的完整消息文本
     */
    String encode(RoomMessage message);

    /**
     * 解析已有弹幕，不重新发号或修改正文。
     *
     * @param payload 消息队列中的原始文本
     * @return 已通过协议和业务校验的弹幕
     * @throws InvalidRoomMessageException 当前记录不符合消息契约，可以单独过滤
     */
    RoomMessage decode(String payload);
}
