package com.liveflow.core.room.message.persistence;

import com.liveflow.core.room.message.model.RoomMessage;
import java.util.concurrent.CompletableFuture;

/** 房间弹幕发布契约，不向业务层暴露具体消息中间件。 */
public interface RoomMessagePublisher {
    /**
     * 异步发布弹幕。
     *
     * <p>Future 正常完成表示发布目标已按配置确认接收，不表示消息已广播或落库。
     * 异常结果区分尚未发出和无法确认是否发出；调用本身仍可能因元数据或发送缓冲区等待而阻塞。</p>
     *
     * @param roomMessage 已校验并分配房间序号的弹幕
     * @return 发布结果；异常完成时原因是 RoomMessagePublishException
     */
    CompletableFuture<Void> publish(RoomMessage roomMessage);
}
