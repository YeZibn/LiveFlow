package com.liveflow.infrastructure.room.repository;

import com.liveflow.core.room.message.model.RoomMessage;
import com.liveflow.core.room.message.persistence.RoomMessageHistoryRepository;
import com.liveflow.infrastructure.room.dao.RoomMessageHistoryMapper;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Repository;

/** MySQL 弹幕历史仓储：将一批弹幕转换成一条多行插入语句。 */
@Repository
@Profile("mysql")
public class RoomMessageHistoryRepositoryImpl implements RoomMessageHistoryRepository {
    private final RoomMessageHistoryMapper roomMessageHistoryMapper;

    /** @param roomMessageHistoryMapper 历史消息 SQL 映射 */
    public RoomMessageHistoryRepositoryImpl(RoomMessageHistoryMapper roomMessageHistoryMapper) {
        this.roomMessageHistoryMapper = Objects.requireNonNull(roomMessageHistoryMapper, "弹幕历史 Mapper 不能为空");
    }

    /**
     * 一批只执行一条 SQL，由 InnoDB 保证语句原子性。
     * 历史监听器没有外层事务，Mapper 正常返回后才可以确认位点。
     *
     * @param messages 本次拉取中通过校验的弹幕，顺序与消费顺序相同
     */
    @Override
    public void saveBatch(List<RoomMessage> messages) {
        if (messages.isEmpty()) {
            return;
        }

        List<RoomMessageHistoryMapper.NewRoomMessage> rows = new ArrayList<>(messages.size());
        for (RoomMessage message : messages) {
            // DATETIME(3) 不保存时区，统一转换为 UTC 并截断到毫秒。
            LocalDateTime createdAt = LocalDateTime.ofInstant(
                    message.createdAt().truncatedTo(ChronoUnit.MILLIS), ZoneOffset.UTC);
            rows.add(new RoomMessageHistoryMapper.NewRoomMessage(
                    message.messageId().toString(), message.roomId().toString(), message.roomSeq(),
                    message.senderId(), message.content(), createdAt));
        }
        roomMessageHistoryMapper.insertBatch(rows);
    }
}
