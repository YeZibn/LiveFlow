package com.liveflow.api.room.integration;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.LiveFlowApplication;
import com.liveflow.core.room.exception.RoomFailure;
import com.liveflow.core.room.model.Room;
import com.liveflow.core.room.persistence.RoomRepository;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

/** 使用真实 MySQL 验证主键回填、事务回读、查询和不同唯一约束的错误映射。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_MYSQL_INTEGRATION", matches = "true")
class RoomRepositoryMySqlTest {
    /** 在真实数据库中区分房主唯一冲突与房间标识冲突。 */
    @Test
    void savesReadsAndClassifiesUniqueConflicts() {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(LiveFlowApplication.class)
                .profiles("mysql").web(WebApplicationType.NONE).run()) {
            JdbcTemplate jdbc = context.getBean(JdbcTemplate.class);
            RoomRepository rooms = context.getBean(RoomRepository.class);
            String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
            String firstUser = "repo_a_" + suffix;
            String secondUser = "repo_b_" + suffix;
            UUID roomId = UUID.randomUUID();
            long firstId = 0;
            long secondId = 0;
            try {
                jdbc.update("INSERT INTO users(username, password_hash, created_at, updated_at) "
                        + "VALUES (?, 'test-hash', UTC_TIMESTAMP(3), UTC_TIMESTAMP(3))", firstUser);
                jdbc.update("INSERT INTO users(username, password_hash, created_at, updated_at) "
                        + "VALUES (?, 'test-hash', UTC_TIMESTAMP(3), UTC_TIMESTAMP(3))", secondUser);
                firstId = jdbc.queryForObject("SELECT id FROM users WHERE username = ?", Long.class, firstUser);
                secondId = jdbc.queryForObject("SELECT id FROM users WHERE username = ?", Long.class, secondUser);
                long ownerId = firstId;
                long otherId = secondId;
                Room created = rooms.create(roomId, ownerId, "房间😀");
                assertTrue(created.id() > 0);
                assertEquals(roomId, created.roomId());
                assertEquals(ownerId, created.ownerUserId());
                assertEquals("房间😀", created.title());
                assertNotNull(created.createdAt());
                assertEquals(created, rooms.findByRoomId(roomId));
                assertNull(rooms.findByRoomId(UUID.randomUUID()));
                assertEquals(RoomFailure.Code.ROOM_ALREADY_EXISTS, assertThrows(RoomFailure.class,
                        () -> rooms.create(UUID.randomUUID(), ownerId, "duplicate owner")).code());
                assertEquals(RoomFailure.Code.ROOM_ID_CONFLICT, assertThrows(RoomFailure.class,
                        () -> rooms.create(roomId, otherId, "duplicate UUID")).code());
                assertEquals(RoomFailure.Code.STORAGE_UNAVAILABLE, assertThrows(RoomFailure.class,
                        () -> rooms.create(UUID.randomUUID(), Long.MAX_VALUE, "missing owner")).code());
                assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM rooms WHERE owner_user_id = ?",
                        Integer.class, ownerId));
            } finally {
                jdbc.update("DELETE FROM rooms WHERE room_uuid = ?", roomId.toString());
                if (firstId != 0) jdbc.update("DELETE FROM users WHERE id = ?", firstId);
                if (secondId != 0) jdbc.update("DELETE FROM users WHERE id = ?", secondId);
            }
        }
    }
}
