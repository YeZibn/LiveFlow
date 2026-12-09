package com.liveflow.core.room.service;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.exception.RoomFailure;
import com.liveflow.core.room.model.Room;
import com.liveflow.core.room.persistence.RoomRepository;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** 验证房间用例在调用仓储前校验并规范化输入。 */
class RoomServiceTest {
    private final MemoryRooms rooms = new MemoryRooms();
    private final RoomService service = new RoomService(rooms);

    @Test
    void createsRoomWithNormalizedTitleAndGeneratedUuid() {
        Room room = service.create(42, "  游戏直播  ");
        assertEquals(42, room.ownerUserId());
        assertEquals("游戏直播", room.title());
        assertEquals(4, room.roomId().version());
        assertEquals(room, service.findByRoomId(room.roomId()));
        assertNull(service.findByRoomId(UUID.randomUUID()));
    }

    @Test
    void rejectsInvalidInputBeforeWritingAndPropagatesRepositoryFailure() {
        assertEquals(RoomFailure.Code.INVALID_TITLE,
                assertThrows(RoomFailure.class, () -> service.create(42, "  ")).code());
        assertThrows(IllegalArgumentException.class, () -> service.create(0, "标题"));
        assertEquals(0, rooms.writes);
        rooms.fail = true;
        assertEquals(RoomFailure.Code.ROOM_ALREADY_EXISTS,
                assertThrows(RoomFailure.class, () -> service.create(42, "标题")).code());
    }

    /** 用内存替身验证编排，数据库唯一约束由 MySQL 集成测试验证。 */
    private static final class MemoryRooms implements RoomRepository {
        private Room saved;
        private int writes;
        private boolean fail;
        @Override public Room create(UUID id, long owner, String title) {
            writes++;
            if (fail) throw new RoomFailure(RoomFailure.Code.ROOM_ALREADY_EXISTS);
            saved = new Room(1, id, owner, title, Instant.parse("2026-01-01T00:00:00Z"));
            return saved;
        }
        @Override public Room findByRoomId(UUID id) {
            return saved != null && saved.roomId().equals(id) ? saved : null;
        }
    }
}
