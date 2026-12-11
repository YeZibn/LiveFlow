package com.liveflow.infrastructure.room.dao;

import java.time.LocalDateTime;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;

/** 历史弹幕 SQL 映射；业务转换和重复键处理由仓储负责。 */
@Mapper
public interface RoomMessageHistoryMapper {
    /**
     * 使用普通 INSERT 插入一条历史弹幕。
     * 唯一键重复时数据库抛出异常，不使用可能掩盖其他错误的 INSERT IGNORE。
     * @param row 已转换为数据库字段类型的弹幕
     * @return 插入的行数，正常为 1
     */
    @Insert("""
            INSERT INTO room_messages (message_id, room_uuid, room_seq, sender_user_id, content, created_at)
            VALUES (#{messageId}, #{roomUuid}, #{roomSeq}, #{senderUserId}, #{content}, #{createdAt})
            """)
    int insert(NewRoomMessage row);

    /**
     * 历史弹幕插入参数；时间已转换为 UTC 日期时间并截断到毫秒。
     * @param messageId 弹幕 UUID 字符串
     * @param roomUuid 房间 UUID 字符串
     * @param roomSeq 房间内业务序号
     * @param senderUserId 发送者账号 ID
     * @param content 已校验正文
     * @param createdAt UTC 日期时间
     */
    record NewRoomMessage(String messageId, String roomUuid, long roomSeq, long senderUserId,
            String content, LocalDateTime createdAt) {}
}
