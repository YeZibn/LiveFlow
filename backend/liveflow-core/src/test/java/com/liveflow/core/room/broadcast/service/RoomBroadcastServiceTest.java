package com.liveflow.core.room.broadcast.service;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.broadcast.exception.RoomBroadcastException;
import com.liveflow.core.room.broadcast.model.RoomBroadcastMessage;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** 发布端结果不确定时跳过本批，下一批仍可正常发布。 */
class RoomBroadcastServiceTest {
    /** 空批次不发布，发布失败后不重放整批。 */
    @Test
    void skipsEmptyBatchAndNeverReplaysAFailedBatch() {
        List<List<RoomBroadcastMessage>> attempts = new ArrayList<>();
        RoomBroadcastService roomBroadcastService = new RoomBroadcastService(messages -> {
            attempts.add(messages);
            if (attempts.size() == 1) {
                throw new RoomBroadcastException(new IllegalStateException());
            }
        });
        UUID roomId = UUID.randomUUID();
        var first = List.of(new RoomBroadcastMessage(roomId, "1"));
        var second = List.of(new RoomBroadcastMessage(roomId, "2"));
        roomBroadcastService.broadcast(List.of());
        roomBroadcastService.broadcast(first);
        roomBroadcastService.broadcast(second);
        assertEquals(List.of(first, second), attempts);
    }
}
