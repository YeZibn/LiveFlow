package com.liveflow.infrastructure.message;

import com.liveflow.core.auth.session.AuthSessionStore.SessionState;
import com.liveflow.core.auth.session.AuthSessionStore.SessionTarget;
import com.liveflow.core.profile.mapper.UserProfileMapper;
import com.liveflow.core.profile.service.UserDisplayNameCache;
import com.liveflow.core.profile.service.UserProfileService;
import com.liveflow.core.room.service.RoomDetailsStore;
import com.liveflow.infrastructure.auth.AuthSessionRepository;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ResultSetExtractor;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** 验证第一阶段热路径优化（O1/O2/O5）的核心缓存与批处理行为。 */
class HotPathOptimizationTest {

    @Test
    void displayNameCacheHitSkipsMysqlAndSaveRefreshesCaches() {
        var mapper = mock(UserProfileMapper.class);
        var tx = mock(PlatformTransactionManager.class);
        when(tx.getTransaction(any())).thenReturn(new SimpleTransactionStatus());
        var cache = mock(UserDisplayNameCache.class);
        var roomDetails = mock(RoomDetailsStore.class);
        var service = new UserProfileService(mapper, tx, cache, roomDetails);

        when(cache.find(7L)).thenReturn(Optional.of("缓存昵称"));
        assertThat(service.readDisplayName(7L)).isEqualTo("缓存昵称");
        verifyNoInteractions(mapper);

        when(cache.find(8L)).thenReturn(Optional.empty());
        when(mapper.find(8L)).thenReturn(new UserProfileMapper.Row(8L, "User8", "新昵称", "default", ""));
        assertThat(service.readDisplayName(8L)).isEqualTo("新昵称");
        verify(cache).put(8L, "新昵称");

        when(mapper.find(7L)).thenReturn(new UserProfileMapper.Row(7L, "User7", "改后昵称", "blue", "hi"));
        var saved = service.save(7L, "改后昵称", "blue", "hi");
        assertThat(saved.displayName()).isEqualTo("改后昵称");
        verify(cache).put(7L, "改后昵称");
        verify(roomDetails).evictByOwner(7L);
    }

    @Test
    @SuppressWarnings("unchecked")
    void processingBlocksCachesSnapshotAndInvalidatesOnRecord() {
        var jdbc = mock(JdbcTemplate.class);
        var topology = new RoomMessageTopology("test", 6);
        var blocks = new RoomProcessingBlocks(jdbc, topology, "node-1", 5000L);
        String roomId = "11111111-1111-4111-8111-111111111111";

        when(jdbc.query(anyString(), any(ResultSetExtractor.class), any(), any()))
                .thenReturn(new Object[0]); // unused, overridden below
        // 直接使用真实 ResultSetExtractor 执行路径的替代：返回空集合后再验证 record 触发二次查询
        when(jdbc.query(anyString(), any(ResultSetExtractor.class), any(), any()))
                .thenAnswer(invocation -> {
                    var rs = mock(java.sql.ResultSet.class);
                    when(rs.next()).thenReturn(false);
                    return ((ResultSetExtractor<?>) invocation.getArgument(1)).extractData(rs);
                });

        assertThat(blocks.blockedRooms(List.of(roomId))).isEmpty();
        assertThat(blocks.blockedRooms(List.of(roomId))).isEmpty();
        verify(jdbc, times(1)).query(anyString(), any(ResultSetExtractor.class), any(), any());

        blocks.record(topology.group("history"), topology.topic("accepted"), 0, roomId, "OFFSET_OUT_OF_RANGE", 1L);
        assertThat(blocks.blockedRooms(List.of(roomId))).isEmpty();
        verify(jdbc, times(2)).query(anyString(), any(ResultSetExtractor.class), any(), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void authSessionBatchCheckMapsActiveInactiveAndReplacedViaPipeline() {
        var redis = mock(StringRedisTemplate.class);
        var repo = new AuthSessionRepository(redis);
        UUID s1 = UUID.randomUUID();
        UUID s2 = UUID.randomUUID();
        UUID s3Old = UUID.randomUUID();
        UUID s3New = UUID.randomUUID();

        // 去重后按 [1L, 2L, 3L] 顺序返回当前 sessionId：1L 有效，2L 缺失，3L 已被 s3New 替换
        when(redis.executePipelined(any(RedisCallback.class)))
                .thenReturn(Arrays.asList(s1.toString(), null, s3New.toString()));

        var states = repo.checkCurrentBatch(List.of(
                new SessionTarget(1L, s1),
                new SessionTarget(2L, s2),
                new SessionTarget(3L, s3Old),
                new SessionTarget(3L, s3New)));

        assertThat(states).containsExactly(
                SessionState.ACTIVE,
                SessionState.INACTIVE,
                SessionState.REPLACED,
                SessionState.ACTIVE);
        verify(redis, times(1)).executePipelined(any(RedisCallback.class));
    }
}
