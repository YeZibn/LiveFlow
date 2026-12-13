package com.liveflow.api.room.websocket.connection;

import java.util.concurrent.CompletableFuture;

/** 记录连接异步事件，供测试线程等待并核对触发事件的连接。 */
public final class RecordingConnectionListener implements WebSocketConnection.Listener {
    final CompletableFuture<WebSocketConnection> timedOut = new CompletableFuture<>();
    final CompletableFuture<WebSocketConnection> sendFailed = new CompletableFuture<>();

    @Override
    public void onAuthenticationTimeout(WebSocketConnection connection) {
        timedOut.complete(connection);
    }

    @Override
    public void onMessageSendFailure(WebSocketConnection connection) {
        sendFailed.complete(connection);
    }
}
