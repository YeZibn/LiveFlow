package com.liveflow.core.room.message.model;

import java.time.Instant;
import java.util.UUID;

/**
 * 通过业务校验的房间弹幕；创建对象并不代表消息已经保存或投递。
 * @param messageId 服务端生成的消息标识
 * @param roomId 所属房间标识
 * @param roomSeq 房间内递增业务序号，允许存在缺口
 * @param senderId 从已认证会话取得的发送者账号 ID
 * @param content 已规范化并通过校验的正文
 * @param createdAt 服务端创建弹幕对象的时间，不表示 Kafka 确认时间
 */
public record RoomMessage(UUID messageId, UUID roomId, long roomSeq, long senderId, String content,
        Instant createdAt) {}
