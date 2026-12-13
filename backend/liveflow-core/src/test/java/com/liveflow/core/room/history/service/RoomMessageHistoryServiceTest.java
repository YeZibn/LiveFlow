package com.liveflow.core.room.history.service;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.history.exception.HistorySaveException;
import com.liveflow.core.room.history.exception.HistoryStorageException;
import com.liveflow.core.room.message.model.RoomMessage;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** 只验证业务层的保存顺序和失败下标，无需启动数据库或 Kafka。 */
class RoomMessageHistoryServiceTest {
    /** 对外房间标识，用于跨实例定位同一房间。 */
    private final UUID roomId = UUID.randomUUID();

    /** 构造可追踪的测试弹幕，供批次处理断言使用。 */
    private RoomMessage message(long sequence) {
        return new RoomMessage(UUID.randomUUID(), roomId, sequence, 42L, "测试", Instant.now());
    }

    /** 正常批次只提交一次，空批次跳过仓储。 */
    @Test
    void savesValidBatchOnceAndIgnoresEmptyBatch() {
        List<List<RoomMessage>> writes = new ArrayList<>();
        RoomMessageHistoryService roomMessageHistoryService = new RoomMessageHistoryService(writes::add);
        List<RoomMessage> batch = List.of(message(1), message(2));
        roomMessageHistoryService.save(List.of());
        roomMessageHistoryService.save(batch);
        assertEquals(List.of(batch), writes);
    }

    /** 定位首个失败下标，供消费端映射回原始记录。 */
    @Test
    void stopsAtFirstFailedRowAndReturnsItsIndex() {
        RoomMessage first = message(1);
        RoomMessage broken = message(2);
        List<RoomMessage> batch = List.of(first, broken, message(3));
        List<List<RoomMessage>> writes = new ArrayList<>();
        RoomMessageHistoryService roomMessageHistoryService = new RoomMessageHistoryService(messages -> {
            writes.add(messages);
            if (messages.contains(broken)) {
                throw new HistoryStorageException(new IllegalStateException());
            }
        });
        HistorySaveException failure = assertThrows(HistorySaveException.class, () -> roomMessageHistoryService.save(batch));
        assertEquals(1, failure.failedIndex());
        assertEquals(List.of(batch, List.of(first), List.of(broken)), writes);
    }

    /** 输入本身只有一条时，失败后直接上报下标零，无需再逐条定位。 */
    @Test
    void doesNotRetryASingleFailedRow() {
        List<List<RoomMessage>> writes = new ArrayList<>();
        RoomMessageHistoryService roomMessageHistoryService = new RoomMessageHistoryService(messages -> {
            writes.add(messages);
            throw new HistoryStorageException(new IllegalStateException());
        });
        HistorySaveException failure = assertThrows(HistorySaveException.class, () -> roomMessageHistoryService.save(List.of(message(1))));
        assertEquals(0, failure.failedIndex());
        assertEquals(1, writes.size());
    }
}
