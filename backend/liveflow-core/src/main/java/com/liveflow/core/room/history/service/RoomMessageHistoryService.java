package com.liveflow.core.room.history.service;

import com.liveflow.core.room.history.exception.HistorySaveException;
import com.liveflow.core.room.history.exception.HistoryStorageException;
import com.liveflow.core.room.history.persistence.RoomMessageHistoryRepository;
import com.liveflow.core.room.message.model.RoomMessage;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

/**
 * 编排历史弹幕的批量存储和失败降级。每次仓储调用独立完成写入，
 * 不使用覆盖整个降级过程的事务，避免后续失败撤销之前已经成功的记录。
 */
@Service
@Profile("mysql")
public class RoomMessageHistoryService {
    /** 记录故障和定位信息，避免输出凭证及消息正文。 */
    private static final Logger log = LoggerFactory.getLogger(RoomMessageHistoryService.class);
    /** 将已解码的弹幕持久化到历史存储。 */
    private final RoomMessageHistoryRepository roomMessageHistoryRepository;

    /** @param roomMessageHistoryRepository 支持幂等批量写入的历史仓储 */
    public RoomMessageHistoryService(RoomMessageHistoryRepository roomMessageHistoryRepository) {
        this.roomMessageHistoryRepository = roomMessageHistoryRepository;
    }

    /**
     * 优先整批写入。批量失败时从第一条开始逐条定位，已保存的弹幕由仓储去重。
     * 定位到首条失败弹幕后停止，将后续记录留给调用方重新投递。
     *
     * @param messages 按原顺序排列的有效弹幕，空批次直接返回
     * @throws HistorySaveException 单条写入失败，包含当前有效列表中的下标
     */
    public void save(List<RoomMessage> messages) {
        if (messages.isEmpty()) {
            return;
        }
        try {
            roomMessageHistoryRepository.saveBatch(messages);
            return;
        } catch (HistoryStorageException failure) {
            // 单条失败已经能精确定位，避免在同一次调用中重复写入。
            if (messages.size() == 1) {
                throw new HistorySaveException(0, failure);
            }
            log.warn("历史弹幕批量写入失败，按顺序逐条定位，数量={}", messages.size());
        }

        for (int index = 0; index < messages.size(); index++) {
            try {
                roomMessageHistoryRepository.saveBatch(List.of(messages.get(index)));
            } catch (HistoryStorageException failure) {
                throw new HistorySaveException(index, failure);
            }
        }
    }
}
