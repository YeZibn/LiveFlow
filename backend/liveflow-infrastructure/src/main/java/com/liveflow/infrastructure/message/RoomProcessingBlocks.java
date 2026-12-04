package com.liveflow.infrastructure.message;

import com.liveflow.core.room.message.RoomHistoryProtection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

/** MySQL 持久阻断由接任方读取，保留用于极端位点越界处置，并提供可配置本地短缓存。 */
@Repository
class RoomProcessingBlocks implements RoomHistoryProtection {
    private final JdbcTemplate jdbc;
    private final RoomMessageTopology topology;
    private final String instanceId;
    private final long cacheTtlNanos;
    private volatile BlockSnapshot historyBlocks;

    RoomProcessingBlocks(JdbcTemplate jdbc, RoomMessageTopology topology, String instanceId) {
        this(jdbc, topology, instanceId, 1500L);
    }

    @Autowired
    RoomProcessingBlocks(JdbcTemplate jdbc, RoomMessageTopology topology,
            @Value("${liveflow.instance-id:local}") String instanceId,
            @Value("${liveflow.room-messages.v2.block-cache-millis:1500}") long cacheTtlMillis) {
        if (cacheTtlMillis < 0) {
            throw new IllegalArgumentException("阻断表缓存 TTL 不能为负数");
        }
        this.jdbc = jdbc;
        this.topology = topology;
        this.instanceId = instanceId;
        this.cacheTtlNanos = TimeUnit.MILLISECONDS.toNanos(cacheTtlMillis);
    }

    /** @param group 职责组
     * @param topic 事件主题
     * @param partition 故障分区
     * @param roomId 房间 UUID，分区级阻断传空字符串
     * @param reason 可持久定位的故障原因
     * @param offset 已观察到的故障位置
     */
    void record(String group, String topic, int partition, String roomId, String reason, Long offset) {
        jdbc.update("""
                INSERT INTO room_message_processing_blocks
                    (consumer_group, topic_name, partition_no, room_id, reason,
                     observed_offset, reported_by, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, UTC_TIMESTAMP(3)) AS incoming
                ON DUPLICATE KEY UPDATE reason=incoming.reason, observed_offset=incoming.observed_offset,
                    reported_by=incoming.reported_by, updated_at=incoming.updated_at, revision=room_message_processing_blocks.revision+1
                """, group, topic, partition, roomId, reason, offset, instanceId);
        // 本机写入新阻断后立即失效本地快照，避免等待短缓存过期。
        historyBlocks = null;
    }

    /** @param group 职责组
     * @param topic 事件主题
     * @return 该职责下所有需要暂停的分区，包括切换时尚未处置的旧历史冲突分区
     */
    Set<Integer> partitions(String group, String topic) {
        return Set.copyOf(jdbc.queryForList("""
                SELECT DISTINCT partition_no FROM room_message_processing_blocks
                WHERE consumer_group=? AND topic_name=?
                """, Integer.class, group, topic));
    }

    /** @param roomIds 同一历史查询批次中的房间
     * @return 当前历史快照内被阻断的房间
     */
    @Override
    public Set<String> blockedRooms(List<String> roomIds) {
        if (roomIds.isEmpty()) return Set.of();
        BlockSnapshot snapshot = loadHistoryBlocks();
        if (snapshot.blockedRooms().isEmpty() && snapshot.blockedPartitions().isEmpty()) {
            return Set.of();
        }
        Set<String> affected = new HashSet<>();
        for (String room : roomIds) {
            if (snapshot.blockedRooms().contains(room)
                    || snapshot.blockedPartitions().contains(topology.partition(room))) {
                affected.add(room);
            }
        }
        return affected;
    }

    private BlockSnapshot loadHistoryBlocks() {
        if (cacheTtlNanos == 0) {
            return queryHistoryBlocks(0);
        }
        long now = System.nanoTime();
        BlockSnapshot current = historyBlocks;
        if (current != null && current.expiresAtNanos() > now) {
            return current;
        }
        synchronized (this) {
            now = System.nanoTime();
            current = historyBlocks;
            if (current != null && current.expiresAtNanos() > now) {
                return current;
            }
            BlockSnapshot refreshed = queryHistoryBlocks(now + cacheTtlNanos);
            historyBlocks = refreshed;
            return refreshed;
        }
    }

    private BlockSnapshot queryHistoryBlocks(long expiresAtNanos) {
        // 当前分区数固定且阻断只记录明确异常，批读后按房间匹配，避免逐连接查库。
        return jdbc.query("""
                SELECT partition_no, room_id FROM room_message_processing_blocks
                WHERE consumer_group=? AND topic_name=?
                """, rows -> {
            Set<String> blocked = new HashSet<>();
            Set<Integer> blockedPartitions = new HashSet<>();
            while (rows.next()) {
                String room = rows.getString("room_id");
                if (room.isEmpty()) blockedPartitions.add(rows.getInt("partition_no"));
                else blocked.add(room);
            }
            return new BlockSnapshot(Set.copyOf(blocked), Set.copyOf(blockedPartitions), expiresAtNanos);
        }, topology.group("history"), topology.topic("accepted"));
    }

    private record BlockSnapshot(Set<String> blockedRooms, Set<Integer> blockedPartitions, long expiresAtNanos) {}
}
