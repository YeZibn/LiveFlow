package com.liveflow.infrastructure.room.history.mysql.mapper;

import java.time.LocalDateTime;
import java.util.List;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

/** 历史弹幕 SQL 映射；重复键保留原行，其他数据库错误向上抛出。 */
@Mapper
public interface RoomMessageHistoryMapper {
    /**
     * 将非空列表展开为一条多行 INSERT。重复行保留已有正文，其他行继续插入。
     * content = content 取原行的值，不引用待插入的新正文。
     * 避免对自增 id 自赋值，同批重复时可能与本次分配的自增值冲突。
     * 两个唯一索引都走同一分支，不再按受影响行数推断哪种键发生冲突。
     *
     * @param rows 已转换为数据库字段类型的历史弹幕
     */
    @Insert("""
            <script>
            INSERT INTO room_messages (message_id, room_uuid, room_seq, sender_user_id, content, created_at)
            VALUES
            <foreach collection="rows" item="row" separator=",">
                (#{row.messageId}, #{row.roomUuid}, #{row.roomSeq},
                 #{row.senderUserId}, #{row.content}, #{row.createdAt})
            </foreach>
            ON DUPLICATE KEY UPDATE content = content
            </script>
            """)
    void insertBatch(@Param("rows") List<NewRoomMessage> rows);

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
