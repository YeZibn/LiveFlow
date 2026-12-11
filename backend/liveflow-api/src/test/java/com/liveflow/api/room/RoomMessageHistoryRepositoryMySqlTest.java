package com.liveflow.api.room;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.LiveFlowApplication;
import com.liveflow.core.room.message.model.RoomMessage;
import com.liveflow.core.room.message.persistence.RoomMessageHistoryRepository;
import com.liveflow.core.room.message.persistence.RoomMessageHistoryRepository.SaveResult;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** 使用独立 MySQL 验证历史写入、唯一键分类、事务提交与并发重复消费。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_MYSQL_INTEGRATION", matches = "true")
class RoomMessageHistoryRepositoryMySqlTest {
    @Test
    void savesSkipsBothDuplicatesAndCommitsIndependently() throws Exception {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(LiveFlowApplication.class)
                .profiles("mysql").web(WebApplicationType.NONE).run()) {
            RoomMessageHistoryRepository roomMessageHistoryRepository = context.getBean(RoomMessageHistoryRepository.class);
            JdbcTemplate jdbcTemplate = context.getBean(JdbcTemplate.class);
            UUID roomId = UUID.randomUUID();
            UUID messageId = UUID.randomUUID();
            Instant createdAt = Instant.parse("2026-12-11T01:02:03.123456789Z");
            RoomMessage roomMessage = new RoomMessage(messageId, roomId, 1, 42, "弹幕😀", createdAt);
            try {
                // 外层事务回滚不会撤销 REQUIRES_NEW 的历史写入。
                TransactionTemplate transactionTemplate = new TransactionTemplate(context.getBean(PlatformTransactionManager.class));
                transactionTemplate.executeWithoutResult(status -> {
                    assertEquals(SaveResult.INSERTED, roomMessageHistoryRepository.save(roomMessage));
                    status.setRollbackOnly();
                });
                assertEquals(1, jdbcTemplate.queryForObject("SELECT COUNT(*) FROM room_messages WHERE message_id = ?",
                        Integer.class, messageId.toString()));
                assertEquals(LocalDateTime.parse("2026-12-11T01:02:03.123"), jdbcTemplate.queryForObject(
                        "SELECT created_at FROM room_messages WHERE message_id = ?", LocalDateTime.class, messageId.toString()));
                assertEquals(SaveResult.DUPLICATE_MESSAGE, roomMessageHistoryRepository.save(
                        new RoomMessage(messageId, UUID.randomUUID(), 2, 42, "不同内容", createdAt)));
                assertEquals(SaveResult.DUPLICATE_SEQUENCE, roomMessageHistoryRepository.save(
                        new RoomMessage(UUID.randomUUID(), roomId, 1, 42, "其他弹幕", createdAt)));
                // 不允许将字段长度等其他存储错误误判为重复。
                assertThrows(DataAccessException.class, () -> roomMessageHistoryRepository.save(
                        new RoomMessage(UUID.randomUUID(), roomId, 2, 42, "x".repeat(101), createdAt)));

                RoomMessage concurrent = new RoomMessage(UUID.randomUUID(), roomId, 3, 42, "并发", createdAt);
                CountDownLatch start = new CountDownLatch(1);
                try (ExecutorService executorService = Executors.newFixedThreadPool(2)) {
                    Future<SaveResult> first = executorService.submit(() -> { start.await(); return roomMessageHistoryRepository.save(concurrent); });
                    Future<SaveResult> second = executorService.submit(() -> { start.await(); return roomMessageHistoryRepository.save(concurrent); });
                    start.countDown();
                    SaveResult firstResult = first.get();
                    SaveResult secondResult = second.get();
                    assertTrue((firstResult == SaveResult.INSERTED && secondResult == SaveResult.DUPLICATE_MESSAGE)
                            || (secondResult == SaveResult.INSERTED && firstResult == SaveResult.DUPLICATE_MESSAGE)
                            || (firstResult == SaveResult.INSERTED && secondResult == SaveResult.DUPLICATE_SEQUENCE)
                            || (secondResult == SaveResult.INSERTED && firstResult == SaveResult.DUPLICATE_SEQUENCE));
                }
                assertEquals(2, jdbcTemplate.queryForObject("SELECT COUNT(*) FROM room_messages WHERE room_uuid = ?",
                        Integer.class, roomId.toString()));
            } finally {
                jdbcTemplate.update("DELETE FROM room_messages WHERE room_uuid = ?", roomId.toString());
            }
        }
    }
}
