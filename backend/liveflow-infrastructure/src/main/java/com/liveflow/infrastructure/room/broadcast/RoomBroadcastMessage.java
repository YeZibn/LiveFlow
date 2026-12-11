package com.liveflow.infrastructure.room.broadcast;

import java.util.Objects;
import java.util.UUID;

/**
 * 等待发布到 Redis 房间频道的消息。
 *
 * <p>roomId 用于确定 Redis 频道；
 * payload 是已经由调用方检查过的消息 JSON。
 *
 * <p>该对象只描述内部广播消息，
 * 不负责解析 Kafka 消息，也不决定 WebSocket 对外消息格式。
 *
 * @param roomId 目标房间 ID
 * @param payload 将要发布的消息 JSON
 */
public record RoomBroadcastMessage(
        UUID roomId,
        String payload
) {

    /**
     * 校验广播消息的必要字段。
     *
     * <p>消息 JSON 的具体字段和格式由创建该对象的调用方检查。
     *
     * @param roomId 目标房间 ID
     * @param payload 已通过调用方校验的消息 JSON
     */
    public RoomBroadcastMessage {
        Objects.requireNonNull(
                roomId,
                "广播房间 ID 不能为空"
        );

        Objects.requireNonNull(
                payload,
                "广播消息内容不能为空"
        );
    }
}
