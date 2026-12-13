package com.liveflow.api.room.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.liveflow.LiveFlowApplication;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;

/** 使用独立 MySQL 测试库验证 Flyway 房间迁移及数据库约束。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_MYSQL_INTEGRATION", matches = "true")
class RoomSchemaMySqlTest {
    /** 检查房间标识、房主唯一约束及房主外键。 */
    @Test
    void enforcesUniqueRoomAndOwnerAndValidOwner() {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(LiveFlowApplication.class)
                .profiles("mysql").web(WebApplicationType.NONE).run()) {
            JdbcTemplate jdbcTemplate = context.getBean(JdbcTemplate.class);
            String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
            String firstUser = "room_a_" + suffix;
            String secondUser = "room_b_" + suffix;
            String roomId = UUID.randomUUID().toString();
            long firstId = 0;
            long secondId = 0;
            try {
                jdbcTemplate.update("INSERT INTO users(username, password_hash, created_at, updated_at) "
                        + "VALUES (?, 'test-hash', UTC_TIMESTAMP(3), UTC_TIMESTAMP(3))", firstUser);
                jdbcTemplate.update("INSERT INTO users(username, password_hash, created_at, updated_at) "
                        + "VALUES (?, 'test-hash', UTC_TIMESTAMP(3), UTC_TIMESTAMP(3))", secondUser);
                firstId = jdbcTemplate.queryForObject("SELECT id FROM users WHERE username = ?", Long.class, firstUser);
                secondId = jdbcTemplate.queryForObject("SELECT id FROM users WHERE username = ?", Long.class, secondUser);
                long ownerId = firstId;
                long otherId = secondId;
                jdbcTemplate.update("INSERT INTO rooms(room_uuid, owner_user_id, title, created_at) "
                        + "VALUES (?, ?, ?, UTC_TIMESTAMP(3))", roomId, ownerId, "直播😀");
                assertEquals("直播😀", jdbcTemplate.queryForObject("SELECT title FROM rooms WHERE room_uuid = ?", String.class, roomId));
                assertThrows(DataIntegrityViolationException.class, () -> jdbcTemplate.update(
                        "INSERT INTO rooms(room_uuid, owner_user_id, title, created_at) VALUES (?, ?, 'x', UTC_TIMESTAMP(3))",
                        UUID.randomUUID().toString(), ownerId));
                assertThrows(DataIntegrityViolationException.class, () -> jdbcTemplate.update(
                        "INSERT INTO rooms(room_uuid, owner_user_id, title, created_at) VALUES (?, ?, 'x', UTC_TIMESTAMP(3))",
                        roomId, otherId));
                assertThrows(DataIntegrityViolationException.class, () -> jdbcTemplate.update(
                        "INSERT INTO rooms(room_uuid, owner_user_id, title, created_at) VALUES (?, ?, 'x', UTC_TIMESTAMP(3))",
                        UUID.randomUUID().toString(), Long.MAX_VALUE));
                assertThrows(DataIntegrityViolationException.class,
                        () -> jdbcTemplate.update("DELETE FROM users WHERE id = ?", ownerId));
            } finally {
                jdbcTemplate.update("DELETE FROM rooms WHERE room_uuid = ?", roomId);
                if (firstId != 0) jdbcTemplate.update("DELETE FROM users WHERE id = ?", firstId);
                if (secondId != 0) jdbcTemplate.update("DELETE FROM users WHERE id = ?", secondId);
            }
        }
    }
}
