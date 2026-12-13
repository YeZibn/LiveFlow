package com.liveflow.api.room.websocket.config;

import com.liveflow.api.room.websocket.handler.RoomWebSocketHandler;
import java.util.ArrayList;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;

/** 房间 WebSocket 地址与可信前端来源配置；连接鉴权由处理器负责。 */
@Configuration(proxyBeanMethods = false)
@EnableWebSocket
@Profile("mysql & redis")
public class RoomWebSocketConfig implements WebSocketConfigurer {
    /** 处理连接生命周期和后续首帧鉴权。 */
    private final RoomWebSocketHandler roomWebSocketHandler;
    /** 允许跨源握手的完整来源。 */
    private final List<String> allowedOrigins;

    /**
     * @param roomWebSocketHandler 房间 WebSocket 处理器
     * @param rawOrigins 逗号分隔的可信前端来源；空值采用同源策略
     */
    public RoomWebSocketConfig(RoomWebSocketHandler roomWebSocketHandler,
            @Value("${liveflow.auth.allowed-origins:}") String rawOrigins) {
        this.roomWebSocketHandler = roomWebSocketHandler;
        // 与现有 HTTP CORS 共用可信来源配置。
        List<String> origins = new ArrayList<>();
        for (String rawOrigin : rawOrigins.split(",")) {
            String origin = rawOrigin.trim();
            if (!origin.isEmpty()) {
                origins.add(origin);
            }
        }
        // 不用通配符信任任意跨源站点。
        for (String origin : origins) {
            if (origin.contains("*")) {
                throw new IllegalArgumentException("WebSocket 可信来源不允许通配符");
            }
        }
        this.allowedOrigins = List.copyOf(origins);
    }

    /**
     * 注册连接地址；连接建立后由处理器校验 Ticket 认证首帧。
     * @param registry Spring WebSocket 注册表
     */
    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        registry.addHandler(roomWebSocketHandler, "/ws/rooms")
                .setAllowedOrigins(allowedOrigins.toArray(String[]::new));
    }
}
