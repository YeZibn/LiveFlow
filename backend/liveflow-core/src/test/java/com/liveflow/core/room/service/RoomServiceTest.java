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
    /** 测试房间的本地存储。 */
    private final MemoryRooms memoryRooms = new MemoryRooms();
    /** 当前测试装配的业务组件。 */
    private final RoomService roomService = new RoomService(memoryRooms);

    /** 保存前规范化标题并生成独立房间标识。 */
    @Test
    void createsRoomWithNormalizedTitleAndGeneratedUuid() {
        Room room = roomService.create(42, "  游戏直播  ");
        assertEquals(42, room.ownerUserId());
        assertEquals("游戏直播", room.title());
        assertEquals(4, room.roomId().version());
        assertEquals(room, roomService.findByRoomId(room.roomId()));
        assertNull(roomService.findByRoomId(UUID.randomUUID()));
    }

    /** 非法输入不写库，真实仓储错误向调用方传递。 */
    @Test
    void rejectsInvalidInputBeforeWritingAndPropagatesRepositoryFailure() {
        assertEquals(RoomFailure.Code.INVALID_TITLE,
                assertThrows(RoomFailure.class, () -> roomService.create(42, "  ")).code());
        assertThrows(IllegalArgumentException.class, () -> roomService.create(0, "标题"));
        assertEquals(0, memoryRooms.writes);
        memoryRooms.fail = true;
        assertEquals(RoomFailure.Code.ROOM_ALREADY_EXISTS,
                assertThrows(RoomFailure.class, () -> roomService.create(42, "标题")).code());
    }

    /** 用内存替身验证编排，数据库唯一约束由 MySQL 集成测试验证。 */
    private static final class MemoryRooms implements RoomRepository {
        /** 保存测试写入的数据，便于核对副作用。 */
        private Room saved;
        /** 记录调用次数，检查失败路径是否产生额外操作。 */
        private int writes;
        /** 启用后模拟底层操作失败。 */
        private boolean fail;
        /** 构造并保存供后续查询的测试房间。 */
        @Override public Room create(UUID id, long owner, String title) {
            writes++;
            if (fail) throw new RoomFailure(RoomFailure.Code.ROOM_ALREADY_EXISTS);
            saved = new Room(1, id, owner, title, Instant.parse("2026-01-01T00:00:00Z"));
            return saved;
        }
        /** 按对外标识查询测试房间，未找到返回 null。 */
        @Override public Room findByRoomId(UUID id) {
            return saved != null && saved.roomId().equals(id) ? saved : null;
        }
    }
}
