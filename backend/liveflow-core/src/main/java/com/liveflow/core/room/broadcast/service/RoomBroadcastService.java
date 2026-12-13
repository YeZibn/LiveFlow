package com.liveflow.core.room.broadcast.service;

import com.liveflow.core.room.broadcast.exception.RoomBroadcastException;
import com.liveflow.core.room.broadcast.model.RoomBroadcastMessage;
import com.liveflow.core.room.broadcast.publisher.RoomBroadcastPublisher;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

/** 实时广播允许丢失。发布结果不确定时跳过当前批次，不阻塞后续弹幕。 */
@Service
@Profile("redis")
public class RoomBroadcastService {
    /** 记录故障和定位信息，避免输出凭证及消息正文。 */
    private static final Logger log = LoggerFactory.getLogger(RoomBroadcastService.class);
    /** 向房间频道批量发布实时消息。 */
    private final RoomBroadcastPublisher roomBroadcastPublisher;

    /** @param roomBroadcastPublisher 将消息发送至各自房间频道的发布器 */
    public RoomBroadcastService(RoomBroadcastPublisher roomBroadcastPublisher) {
        this.roomBroadcastPublisher = roomBroadcastPublisher;
    }

    /**
     * 一批有效弹幕只发布一次。发布器故障时可能已有部分消息送达，
     * 不重新广播，也不向日志写入弹幕正文。
     *
     * @param messages 按接收顺序排列的广播消息，空批次无需发布
     */
    public void broadcast(List<RoomBroadcastMessage> messages) {
        if (messages.isEmpty()) {
            return;
        }
        try {
            roomBroadcastPublisher.publishBatch(messages);
        } catch (RoomBroadcastException failure) {
            log.error("实时广播失败，本批不重试，数量={}，原因={}",
                    messages.size(), failure.getCause().getClass().getSimpleName());
        }
    }
}
