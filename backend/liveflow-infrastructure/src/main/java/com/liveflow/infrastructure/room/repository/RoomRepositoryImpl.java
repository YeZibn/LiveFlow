package com.liveflow.infrastructure.room.repository;

import com.liveflow.core.room.exception.RoomFailure;
import com.liveflow.core.room.model.Room;
import com.liveflow.core.room.persistence.RoomRepository;
import com.liveflow.infrastructure.room.mapper.RoomMapper;
import java.sql.SQLException;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

/** 房间仓储：转换核心模型、执行存储调用并识别明确的唯一键冲突。 */
@Repository
@Profile("mysql")
public class RoomRepositoryImpl implements RoomRepository {
    /** MySQL 唯一约束冲突的厂商错误码。 */
    private static final int MYSQL_DUPLICATE_ENTRY = 1062;
    // MySQL 返回的索引名可能带表前缀，例如 rooms.uk_rooms_owner_user_id。
    /** 用于区分房主重复创建的唯一索引名。 */
    private static final Pattern OWNER_INDEX = Pattern.compile("for key '(?:[^']+\\.)?uk_rooms_owner_user_id'$");
    /** 用于识别房间标识碰撞的唯一索引名。 */
    private static final Pattern ROOM_ID_INDEX = Pattern.compile("for key '(?:[^']+\\.)?uk_rooms_room_uuid'$");
    /** 执行房间表读写并回填主键。 */
    private final RoomMapper roomMapper;

    /** @param roomMapper 房间表 SQL 映射 */
    public RoomRepositoryImpl(RoomMapper roomMapper) {
        this.roomMapper = roomMapper;
    }

    /** 在同一事务内插入并回读数据库生成的字段，回读失败会回滚事务。 */
    @Override
    @Transactional
    public Room create(UUID roomId, long ownerUserId, String title) {
        RoomMapper.NewRoom newRoom = new RoomMapper.NewRoom(roomId.toString(), ownerUserId, title);
        try {
            int insertedRows = roomMapper.insert(newRoom);
            if (insertedRows != 1 || newRoom.id() == null) {
                throw new RoomFailure(RoomFailure.Code.STORAGE_UNAVAILABLE);
            }
            RoomMapper.StoredRoom storedRoom = roomMapper.findById(newRoom.id());
            if (storedRoom == null) {
                throw new RoomFailure(RoomFailure.Code.STORAGE_UNAVAILABLE);
            }
            return toRoom(storedRoom);
        } catch (DuplicateKeyException failure) {
            // 仅将明确识别的索引冲突转换为对应业务错误。
            throw translateDuplicateKey(failure);
        } catch (DataAccessException failure) {
            throw new RoomFailure(RoomFailure.Code.STORAGE_UNAVAILABLE);
        }
    }

    /** 不存在时返回 null；读取失败不能误认为房间不存在。 */
    @Override
    public Room findByRoomId(UUID roomId) {
        try {
            RoomMapper.StoredRoom storedRoom = roomMapper.findByRoomId(roomId.toString());
            if (storedRoom == null) {
                return null;
            }
            return toRoom(storedRoom);
        } catch (DataAccessException failure) {
            throw new RoomFailure(RoomFailure.Code.STORAGE_UNAVAILABLE);
        }
    }

    /** 将 UUID 字符串和按 UTC 保存的 DATETIME 还原为核心模型。 */
    private Room toRoom(RoomMapper.StoredRoom stored) {
        try {
            return new Room(stored.id(), UUID.fromString(stored.roomId()), stored.ownerUserId(), stored.title(),
                    stored.createdAt().toInstant(ZoneOffset.UTC));
        } catch (IllegalArgumentException | NullPointerException failure) {
            throw new RoomFailure(RoomFailure.Code.STORAGE_UNAVAILABLE);
        }
    }

    /** 区分房主与 UUID 唯一索引冲突，无法明确识别时按存储故障处理。 */
    private RoomFailure translateDuplicateKey(DuplicateKeyException failure) {
        Throwable cause = failure.getMostSpecificCause();
        if (cause instanceof SQLException sqlException && sqlException.getErrorCode() == MYSQL_DUPLICATE_ENTRY
                && sqlException.getMessage() != null) {
            String message = sqlException.getMessage();
            if (OWNER_INDEX.matcher(message).find()) {
                return new RoomFailure(RoomFailure.Code.ROOM_ALREADY_EXISTS);
            }
            if (ROOM_ID_INDEX.matcher(message).find()) {
                return new RoomFailure(RoomFailure.Code.ROOM_ID_CONFLICT);
            }
        }
        return new RoomFailure(RoomFailure.Code.STORAGE_UNAVAILABLE);
    }
}
