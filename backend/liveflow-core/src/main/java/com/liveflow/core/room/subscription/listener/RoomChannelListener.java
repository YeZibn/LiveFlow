package com.liveflow.core.room.subscription.listener;

/**
 * 单个房间订阅周期对应的回调接口。
 * 每次订阅都会创建独立实例，调用方通过对象身份区分新旧订阅。
 *
 * <p>频道确认用于唤醒等待进房的连接，消息回调用于向本地成员分发弹幕。两者都不直接写 WebSocket。
 */
public interface RoomChannelListener {
    /** Redis 确认当前频道已订阅（含断线重连后的重新订阅）。 */
    void onSubscribed();

    /**
     * 收到当前频道的一条 UTF-8 弹幕 JSON 消息。
     *
     * @param payload 频道消息解码后的原始文本，传输适配器在组帧时校验 JSON
     */
    void onMessage(String payload);
}
