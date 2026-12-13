package com.liveflow.api.room.integration;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.LiveFlowApplication;
import com.liveflow.core.room.history.exception.HistoryStorageException;
import com.liveflow.core.room.history.persistence.RoomMessageHistoryRepository;
import com.liveflow.core.room.message.model.RoomMessage;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

/** 使用独立 MySQL 验证批量写入、两种唯一键冲突、语句回滚与并发重放。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_MYSQL_INTEGRATION", matches = "true")
class RoomMessageHistoryRepositoryMySqlTest {
    /** 验证重复键保留首条历史，其余合法记录仍可写入。 */
    @Test
    void keepsFirstRecordAndInsertsOtherRows() throws Exception {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(LiveFlowApplication.class)
                .profiles("mysql").web(WebApplicationType.NONE).run()) {
            RoomMessageHistoryRepository roomMessageHistoryRepository = context.getBean(RoomMessageHistoryRepository.class);
            JdbcTemplate jdbcTemplate = context.getBean(JdbcTemplate.class);
            UUID roomId = UUID.randomUUID();
            UUID messageId = UUID.randomUUID();
            Instant createdAt = Instant.parse("2026-12-11T01:02:03.123456789Z");
            RoomMessage roomMessage = new RoomMessage(messageId, roomId, 1, 42, "弹幕😀", createdAt);
            try {
                roomMessageHistoryRepository.saveBatch(List.of());
                roomMessageHistoryRepository.saveBatch(List.of(roomMessage));
                // 分别与已有记录的消息 ID、房间序号冲突，中间和末尾的正常行仍应落库。
                RoomMessage second = new RoomMessage(UUID.randomUUID(), roomId, 2, 42, "第二条", createdAt);
                RoomMessage third = new RoomMessage(UUID.randomUUID(), roomId, 3, 42, "第三条", createdAt);
                List<RoomMessage> batch = List.of(
                        new RoomMessage(messageId, roomId, 9, 42, "不同内容", createdAt),
                        second,
                        new RoomMessage(UUID.randomUUID(), roomId, 1, 42, "其他弹幕", createdAt),
                        new RoomMessage(UUID.randomUUID(), roomId, 2, 42, "批内重复", createdAt),
                        third);
                roomMessageHistoryRepository.saveBatch(batch);
                roomMessageHistoryRepository.saveBatch(batch);
                assertEquals(List.of("弹幕😀", "第二条", "第三条"), jdbcTemplate.queryForList(
                        "SELECT content FROM room_messages WHERE room_uuid = ? ORDER BY room_seq",
                        String.class, roomId.toString()));
                assertEquals(LocalDateTime.parse("2026-12-11T01:02:03.123"), jdbcTemplate.queryForObject(
                        "SELECT created_at FROM room_messages WHERE message_id = ?", LocalDateTime.class, messageId.toString()));

                // 非重复错误要抛出，且错误行之前的正常行也应回滚。
                RoomMessage valid = new RoomMessage(UUID.randomUUID(), roomId, 4, 42, "回滚", createdAt);
                RoomMessage invalid = new RoomMessage(UUID.randomUUID(), roomId, 5, 42, "x".repeat(101), createdAt);
                assertThrows(HistoryStorageException.class, () -> roomMessageHistoryRepository.saveBatch(List.of(valid, invalid)));
                assertEquals(3, jdbcTemplate.queryForObject("SELECT COUNT(*) FROM room_messages WHERE room_uuid = ?",
                        Integer.class, roomId.toString()));

                RoomMessage concurrent = new RoomMessage(UUID.randomUUID(), roomId, 6, 42, "并发", createdAt);
                CountDownLatch start = new CountDownLatch(1);
                try (ExecutorService executorService = Executors.newFixedThreadPool(2)) {
                    Callable<Void> write = () -> {
                        start.await();
                        roomMessageHistoryRepository.saveBatch(List.of(concurrent, third));
                        return null;
                    };
                    Future<Void> first = executorService.submit(write);
                    Future<Void> other = executorService.submit(write);
                    start.countDown();
                    first.get();
                    other.get();
                }
                assertEquals(4, jdbcTemplate.queryForObject("SELECT COUNT(*) FROM room_messages WHERE room_uuid = ?",
                        Integer.class, roomId.toString()));
            } finally {
                jdbcTemplate.update("DELETE FROM room_messages WHERE room_uuid = ?", roomId.toString());
            }
        }
    }
}
