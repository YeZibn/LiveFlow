package com.liveflow.infrastructure.message;

import java.nio.charset.StandardCharsets;
import org.apache.kafka.common.utils.Utils;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** 持有弹幕 Kafka 主题、消费组与可配房间分区约定。 */
@Component
final class RoomMessageTopology {
    private final String prefix;
    private final String namespace;
    private final int partitions;

    RoomMessageTopology(
            @Value("${liveflow.room-messages.v2.kafka-namespace:}") String namespace,
            @Value("${liveflow.room-messages.v2.partitions:6}") int partitions) {
        if (!namespace.matches("[A-Za-z0-9_-]{0,32}")) throw new IllegalArgumentException("弹幕 Kafka 命名无效");
        if (partitions < 1) throw new IllegalArgumentException("弹幕 Kafka 分区数必须为正数");
        this.namespace = namespace.isEmpty() ? "main" : namespace;
        this.prefix = namespace.isEmpty() ? "" : namespace + ".";
        this.partitions = partitions;
    }

    /** @param kind 事件类型
     * @return 包含环境前缀的 Kafka 主题
     */
    String topic(String kind) {
        return prefix + "liveflow.room-message." + kind + ".v1";
    }

    /** @param role 消费职责
     * @return 跨实例共享的消费组标识
     */
    String group(String role) {
        return prefix + "liveflow-room-message-" + role + "-v1";
    }

    /** @return Redis 运行状态使用的 Kafka 命名空间 */
    String namespace() {
        return namespace;
    }

    /** @return 当前环境配置的 accepted 主题分区数 */
    int partitions() {
        return partitions;
    }

    /** @param roomId 规范房间 UUID
     * @return 与 Kafka 默认键分区算法一致的分区编号
     */
    int partition(String roomId) {
        return Utils.toPositive(Utils.murmur2(roomId.getBytes(StandardCharsets.UTF_8))) % partitions;
    }
}
