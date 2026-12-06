package com.liveflow.infrastructure.message;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

/** 生产者和消费者共同使用的 Kafka 连接配置及部署参数。 */
@Component
final class RoomKafkaSettings {
    final Map<String, Object> base;
    final Map<String, Object> consumerBase;
    final short replicas;
    final int minIsr;
    final boolean accepting;
    final boolean enabled;
    final int maxInFlight;

    RoomKafkaSettings(KafkaAdmin kafka,
            @Value("${liveflow.room-messages.v2.replication-factor:1}") short replicas,
            @Value("${liveflow.room-messages.v2.min-insync-replicas:1}") int minIsr,
            @Value("${liveflow.room-messages.v2.accepting:true}") boolean accepting,
            @Value("${liveflow.room-messages.v2.enabled:true}") boolean enabled,
            @Value("${liveflow.room-messages.v2.group-session-millis:10000}") int sessionMillis,
            @Value("${liveflow.room-messages.v2.group-heartbeat-millis:2000}") int heartbeatMillis,
            @Value("${liveflow.room-messages.v2.max-in-flight:1024}") int maxInFlight) {
        if (replicas < 1 || minIsr < 1 || minIsr > replicas
                || heartbeatMillis <= 0 || sessionMillis / 3 < heartbeatMillis
                || maxInFlight < 1) {
            throw new IllegalArgumentException("弹幕 Kafka 配置无效");
        }
        base = Collections.unmodifiableMap(new HashMap<>(kafka.getConfigurationProperties()));
        var consumer = new HashMap<>(base);
        consumer.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, sessionMillis);
        consumer.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, heartbeatMillis);
        consumerBase = Collections.unmodifiableMap(consumer);
        this.replicas = replicas;
        this.minIsr = minIsr;
        this.accepting = accepting;
        this.enabled = enabled;
        this.maxInFlight = maxInFlight;
    }
}
