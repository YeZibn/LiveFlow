package com.liveflow.infrastructure.message;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import java.util.concurrent.atomic.AtomicLongArray;

/** 指标和消费职责同寿命，worker 更换后继续更新同一组数据。 */
final class RoomKafkaConsumerMetrics {
    private final AtomicLongArray lag;
    private final AtomicLongArray since;

    RoomKafkaConsumerMetrics(MeterRegistry registry, String role, int partitions) {
        lag = new AtomicLongArray(partitions);
        since = new AtomicLongArray(partitions);
        clear();
        for (int index = 0; index < partitions; index++) {
            int partition = index;
            var tags = Tags.of("group", role, "partition", Integer.toString(partition));
            registry.gauge("liveflow.room.messages.kafka.lag", tags, lag, values -> values.get(partition));
            registry.gauge("liveflow.room.messages.kafka.lag.age", tags, since, values -> {
                long started = values.get(partition);
                return started == 0 ? 0 : Math.max(0, System.currentTimeMillis() - started);
            });
        }
    }

    void lag(int partition, long value) {
        lag.set(partition, value);
    }

    void pendingSince(int partition, long timestamp) {
        since.set(partition, timestamp);
    }

    void clear(int partition) {
        lag(partition, -1);
        pendingSince(partition, 0);
    }

    void clear() {
        for (int partition = 0; partition < lag.length(); partition++) clear(partition);
    }
}
