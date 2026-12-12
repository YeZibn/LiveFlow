package com.liveflow.infrastructure.room.repository;

import com.liveflow.core.room.message.model.RoomMessage;
import com.liveflow.core.room.message.persistence.RoomMessageHistoryRepository;
import com.liveflow.infrastructure.room.dao.RoomMessageHistoryMapper;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.regex.Pattern;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** MySQL 弹幕历史仓储：转换数据库参数并识别两个约定的唯一键冲突。 */
@Repository
@Profile("mysql")
public class RoomMessageHistoryRepositoryImpl implements RoomMessageHistoryRepository {
    private static final int MYSQL_DUPLICATE_ENTRY = 1062;
    // MySQL 错误中的索引名可能带表前缀，如 room_messages.uk_room_messages_message_id。
    private static final Pattern MESSAGE_ID_INDEX = Pattern.compile(
            "for key '(?:[^']+\\.)?uk_room_messages_message_id'$");
    private static final Pattern ROOM_SEQUENCE_INDEX = Pattern.compile(
            "for key '(?:[^']+\\.)?uk_room_messages_room_seq'$");
    private final RoomMessageHistoryMapper roomMessageHistoryMapper;

    /** @param roomMessageHistoryMapper 历史消息 SQL 映射 */
    public RoomMessageHistoryRepositoryImpl(RoomMessageHistoryMapper roomMessageHistoryMapper) {
        this.roomMessageHistoryMapper = Objects.requireNonNull(roomMessageHistoryMapper, "弹幕历史 Mapper 不能为空");
    }

    /**
     * 在独立数据库事务中写入一条弹幕。
     * 经 Spring 事务代理调用时，事务成功提交后才返回；提交失败会向调用方抛出异常。
     * 两个已知唯一键重复直接跳过，其他数据库错误继续向上抛出。
     * @param roomMessage 待保存的弹幕
     * @return 插入成功或对应的重复结果
     */
    @Override
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public SaveResult save(RoomMessage roomMessage) {
        Objects.requireNonNull(roomMessage, "弹幕不能为空");
        // DATETIME 不保存时区；按约定转成 UTC 并截断到表定义的毫秒精度。
        LocalDateTime createdAt = LocalDateTime.ofInstant(
                roomMessage.createdAt().truncatedTo(ChronoUnit.MILLIS), ZoneOffset.UTC);
        RoomMessageHistoryMapper.NewRoomMessage newMessage = new RoomMessageHistoryMapper.NewRoomMessage(
                roomMessage.messageId().toString(), roomMessage.roomId().toString(), roomMessage.roomSeq(),
                roomMessage.senderId(), roomMessage.content(), createdAt);
        try {
            int insertedRows = roomMessageHistoryMapper.insert(newMessage);
            if (insertedRows != 1) {
                throw new IllegalStateException("弹幕历史插入行数异常：" + insertedRows);
            }
            return SaveResult.INSERTED;
        } catch (DuplicateKeyException failure) {
            // 仅跳过明确识别的两个约定索引；未知冲突不能当作消费成功。
            return classifyDuplicate(failure);
        }
    }

    /** 根据 MySQL 错误码和索引名分类；无法确认时保留原异常。 */
    private SaveResult classifyDuplicate(DuplicateKeyException failure) {
        Throwable cause = failure.getMostSpecificCause();
        if (cause instanceof SQLException sqlException && sqlException.getErrorCode() == MYSQL_DUPLICATE_ENTRY
                && sqlException.getMessage() != null) {
            String message = sqlException.getMessage();
            if (MESSAGE_ID_INDEX.matcher(message).find()) {
                return SaveResult.DUPLICATE_MESSAGE;
            }
            if (ROOM_SEQUENCE_INDEX.matcher(message).find()) {
                return SaveResult.DUPLICATE_SEQUENCE;
            }
        }
        throw failure;
    }
}
