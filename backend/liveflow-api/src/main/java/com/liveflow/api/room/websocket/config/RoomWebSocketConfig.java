package com.liveflow.api.room.websocket.config;

import com.liveflow.api.room.websocket.handler.RoomWebSocketHandler;
import java.util.Arrays;
import java.util.Objects;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;

/**
 * 房间 WebSocket 端点与可信前端来源配置。
 *
 * <p>注册路径固定为 {@code /ws/rooms}，并与 HTTP CORS 共用 {@code liveflow.auth.allowed-origins}
 * 来源列表；禁止使用通配符，空值表示仅允许同源握手。
 */
@Configuration(proxyBeanMethods = false)
@EnableWebSocket
@Profile("mysql & redis")
public class RoomWebSocketConfig implements WebSocketConfigurer {

    /** 房间 WebSocket 连接端点路径。 */
    private static final String ROOM_WS_PATH = "/ws/rooms";

    /** 负责接收协议回调并转发至连接管理器的薄处理器。 */
    private final RoomWebSocketHandler roomWebSocketHandler;

    /** 允许跨源握手的完整来源数组；空数组采用同源策略。 */
    private final String[] allowedOrigins;

    /**
     * 创建房间 WebSocket 配置。
     *
     * @param roomWebSocketHandler 房间 WebSocket 处理器
     * @param rawOrigins           逗号分隔的可信前端来源，空值表示仅同源
     */
    public RoomWebSocketConfig(
            RoomWebSocketHandler roomWebSocketHandler,
            @Value("${liveflow.auth.allowed-origins:}") String rawOrigins) {
        this.roomWebSocketHandler = Objects.requireNonNull(roomWebSocketHandler, "WebSocket 处理器不能为空");
        // 与 HTTP CORS 共用来源配置：去空白、忽略空项并拒绝通配符
        this.allowedOrigins = Arrays.stream(rawOrigins.split(","))
                .map(String::trim)
                .filter(origin -> !origin.isEmpty())
                .peek(origin -> {
                    if (origin.contains("*")) {
                        throw new IllegalArgumentException("WebSocket 可信来源不允许通配符");
                    }
                })
                .toArray(String[]::new);
    }

    /**
     * 注册房间 WebSocket 处理器与允许的握手来源。
     *
     * @param registry Spring WebSocket 注册表
     */
    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        // 连接建立后的首帧鉴权与生命周期由 RoomWebSocketHandler 和 RoomConnectionManager 处理
        registry.addHandler(roomWebSocketHandler, ROOM_WS_PATH)
                .setAllowedOrigins(allowedOrigins);
    }
}
