package com.liveflow.api.room.websocket;

import java.net.http.WebSocket;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.CompletionStage;

/** 测试客户端。先拼接完整文本帧，再让测试线程按到达顺序读取认证响应和弹幕。 */
public final class RoomSocketProbe implements WebSocket.Listener {
    /** 已收到的完整文本消息，测试线程按协议顺序取出并断言。 */
    public final BlockingQueue<String> text = new LinkedBlockingQueue<>();
    /** 正常关闭时记录关闭码，传输失败时把异常交给等待中的测试。 */
    public final CompletableFuture<Integer> closed = new CompletableFuture<>();
    private final StringBuilder buffer = new StringBuilder();

    @Override
    public void onOpen(WebSocket socket) {
        socket.request(1);
    }

    @Override
    public CompletionStage<?> onText(WebSocket socket, CharSequence data, boolean last) {
        buffer.append(data);
        if (last) {
            text.add(buffer.toString());
            buffer.setLength(0);
        }
        socket.request(1);
        return null;
    }

    @Override
    public CompletionStage<?> onClose(WebSocket socket, int code, String reason) {
        closed.complete(code);
        return null;
    }

    @Override
    public void onError(WebSocket socket, Throwable error) {
        closed.completeExceptionally(error);
    }
}
