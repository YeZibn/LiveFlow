package com.liveflow.core.room.connection.transport;

import java.io.IOException;
import java.util.List;
import java.util.UUID;

/**
 * 单条连接的协议适配接口。Core 决定鉴权与批次发送顺序，API 负责解析和写出具体报文。
 * 同一个连接只有一个写入线程，关闭请求也可能来自传输回调或房间回收线程。
 */
public interface WebSocketTransport {
    /** 关闭原因由 API 转换成协议状态码。 */
    enum CloseReason {
        /** 服务停止或连接线程被中断。 */
        GOING_AWAY,
        /** 首帧超时、凭证无效或违反协议。 */
        POLICY_VIOLATION,
        /** 认证帧超过大小上限。 */
        TOO_BIG_TO_PROCESS,
        /** 服务端处理或传输发生异常。 */
        SERVER_ERROR,
        /** 房间订阅不可用，客户端可稍后重新连接。 */
        SERVICE_OVERLOAD
    }

    /** 本次握手对应的唯一连接标识。 */
    String connectionId();

    /** 底层通道当前是否仍允许写入。 */
    boolean isOpen();

    /** 严格检查首帧格式，格式错误按无效 Ticket 处理。 */
    String readTicket(String payload);

    /** 同步写出认证确认，正常返回后才允许该连接接收弹幕。 */
    void sendAuthenticated(UUID roomId) throws IOException;

    /** 按传入顺序组帧并同步发送，单条格式错误不影响其余消息。 */
    void sendMessages(List<String> batch) throws IOException;

    /** 同步写出协议层 Ping 控制帧，用于空闲保活与半开连接探测。 */
    void sendPing() throws IOException;

    /** 关闭底层通道。对端已经断开时无需重复关闭。 */
    void close(CloseReason reason);
}
