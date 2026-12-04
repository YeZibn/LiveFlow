package com.liveflow.infrastructure.message;

import com.liveflow.core.room.message.RoomHistoryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** 通过共享 Redis 租约调度过期历史清理。 */
@Component
public final class RoomKafkaMaintenanceScheduler {
    private static final Logger LOG = LoggerFactory.getLogger(RoomKafkaMaintenanceScheduler.class);
    private final String instanceId;
    private final RoomMaintenanceLease maintenance;
    private final RoomHistoryService history;
    private volatile Object activeRun;

    RoomKafkaMaintenanceScheduler(
            @Value("${liveflow.instance-id:local}") String instanceId,
            RoomMaintenanceLease maintenance,
            RoomHistoryService history) {
        this.instanceId = instanceId;
        this.maintenance = maintenance;
        this.history = history;
    }

    void start() {
        activeRun = new Object();
    }

    void stop() {
        activeRun = null;
    }

    /** 按共享租约清理过期历史。 */
    @Scheduled(fixedDelayString = "${liveflow.room-messages.v2.history-cleanup-millis:30000}")
    public void cleanHistory() {
        Object currentRun = activeRun;
        if (currentRun == null) return;
        try {
            var acquired = maintenance.acquire("history-cleanup");
            if (acquired.isEmpty()) return;
            try (var lease = acquired.get()) {
                history.clean(() -> activeRun == currentRun && lease.renew());
            }
        } catch (RuntimeException failure) {
            LOG.warn("弹幕历史清理将在下一轮恢复 instance={} failure={}", instanceId, failure.getClass().getSimpleName());
        }
    }
}
