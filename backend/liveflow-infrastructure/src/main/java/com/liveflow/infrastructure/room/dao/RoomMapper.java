package com.liveflow.infrastructure.room.dao;

import java.time.LocalDateTime;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Options;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

/** 房间表 SQL 映射，负责执行 SQL 和映射字段。 */
@Mapper
public interface RoomMapper {
    /**
     * 写入房间，创建时间使用数据库 UTC 时钟；MyBatis 回填数据库生成的主键。
     * @param row 新房间插入参数
     * @return 受影响的行数
     */
    @Insert("""
            INSERT INTO rooms (room_uuid, owner_user_id, title, created_at)
            VALUES (#{roomId}, #{ownerUserId}, #{title}, UTC_TIMESTAMP(3))
            """)
    @Options(useGeneratedKeys = true, keyProperty = "id")
    int insert(NewRoom row);

    /** @param id 数据库内部主键 @return 数据库记录，不存在时为 null */
    @Select("""
            SELECT id, room_uuid AS roomId, owner_user_id AS ownerUserId, title, created_at AS createdAt
            FROM rooms WHERE id = #{id}
            """)
    StoredRoom findById(@Param("id") long id);

    /** @param roomId 对外 UUID 字符串 @return 数据库记录，不存在时为 null */
    @Select("""
            SELECT id, room_uuid AS roomId, owner_user_id AS ownerUserId, title, created_at AS createdAt
            FROM rooms WHERE room_uuid = #{roomId}
            """)
    StoredRoom findByRoomId(@Param("roomId") String roomId);

    /** 插入参数；数据库生成的主键在执行后由 MyBatis 回填。 */
    final class NewRoom {
        private Long id;
        private final String roomId;
        private final long ownerUserId;
        private final String title;

        /** @param roomId UUID 字符串 @param ownerUserId 房主 ID @param title 已校验标题 */
        public NewRoom(String roomId, long ownerUserId, String title) {
            this.roomId = roomId;
            this.ownerUserId = ownerUserId;
            this.title = title;
        }

        /** @return 回填的主键，尚未回填时为 null */
        public Long id() {
            return id;
        }
    }

    /**
     * 数据库结果。DATETIME 不含时区，由仓储按 UTC 转换为 Instant。
     * @param id 内部主键 @param roomId UUID 字符串 @param ownerUserId 房主 ID
     * @param title 标题 @param createdAt 数据库记录的 UTC 日期时间
     */
    record StoredRoom(long id, String roomId, long ownerUserId, String title, LocalDateTime createdAt) {}
}
