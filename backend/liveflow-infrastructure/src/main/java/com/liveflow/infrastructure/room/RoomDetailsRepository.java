package com.liveflow.infrastructure.room;

import com.liveflow.core.room.mapper.RoomMapper;
import com.liveflow.core.room.mapper.RoomMapper.DetailsRow;
import com.liveflow.core.room.service.RoomDetailsStore;
import com.liveflow.infrastructure.room.RoomCacheRedis.Failure;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/** 基于独立 room-cache Redis 的房间详情缓存，具备同机并发合并与异常自动降级能力。 */
@Component
final class RoomDetailsRepository implements RoomDetailsStore {
    private static final Logger LOG = LoggerFactory.getLogger(RoomDetailsRepository.class);
    private static final String ABSENT_SENTINEL = "__NONE__";

    private final RoomMapper rooms;
    private final RoomCacheRedis cache;
    private final RoomSourceBudget budget;
    private final JsonMapper json;
    private final ConcurrentHashMap<String, CompletableFuture<Optional<DetailsRow>>> inflight = new ConcurrentHashMap<>();

    @Autowired
    RoomDetailsRepository(RoomMapper rooms, RoomExistenceRepository existence, JsonMapper json) {
        this(rooms, existence.sharedCache(), existence.sharedBudget(), json);
    }

    RoomDetailsRepository(RoomMapper rooms, RoomCacheRedis cache, RoomSourceBudget budget, JsonMapper json) {
        this.rooms = rooms;
        this.cache = cache;
        this.budget = budget;
        this.json = json;
    }

    @Override
    public Optional<DetailsRow> find(String roomId) {
        if (cache == null) {
            return Optional.ofNullable(rooms.findDetails(roomId));
        }
        try {
            String raw = cache.readDetails(roomId);
            if (raw != null) {
                if (ABSENT_SENTINEL.equals(raw)) return Optional.empty();
                return Optional.of(json.readValue(raw, DetailsRow.class));
            }
        } catch (Failure | JacksonException failed) {
            LOG.debug("房间详情缓存读取降级 roomId={} error={}", roomId, failed.getClass().getSimpleName());
            return Optional.ofNullable(rooms.findDetails(roomId));
        }
        return loadShared(roomId);
    }

    @Override
    public void warm(DetailsRow details) {
        if (cache == null || details == null) return;
        try {
            cache.writeDetails(details.roomId(), json.writeValueAsString(details), true);
        } catch (Failure | JacksonException failed) {
            LOG.warn("房间详情缓存预热失败 roomId={} error={}", details.roomId(), failed.getClass().getSimpleName());
        }
    }

    @Override
    public void evict(String roomId) {
        if (cache == null || roomId == null) return;
        try {
            cache.evictDetails(roomId);
        } catch (Failure failed) {
            LOG.warn("房间详情缓存失效失败 roomId={} error={}", roomId, failed.getClass().getSimpleName());
        }
    }

    @Override
    public void evictByOwner(long ownerUserId) {
        if (cache == null) return;
        try {
            RoomMapper.Row row = rooms.find(ownerUserId);
            if (row != null && row.roomId() != null) {
                evict(row.roomId());
            }
        } catch (RuntimeException failed) {
            LOG.warn("按房主失效房间详情缓存失败 userId={} error={}", ownerUserId, failed.getClass().getSimpleName());
        }
    }

    private Optional<DetailsRow> loadShared(String roomId) {
        var own = new CompletableFuture<Optional<DetailsRow>>();
        var running = inflight.putIfAbsent(roomId, own);
        if (running != null) {
            return await(running);
        }
        try {
            Optional<DetailsRow> loaded = fromSource(roomId);
            try {
                if (loaded.isPresent()) {
                    cache.writeDetails(roomId, json.writeValueAsString(loaded.get()), true);
                } else {
                    cache.writeDetails(roomId, ABSENT_SENTINEL, false);
                }
            } catch (Failure | JacksonException failed) {
                LOG.debug("房间详情缓存回填失败 roomId={} error={}", roomId, failed.getClass().getSimpleName());
            }
            own.complete(loaded);
            return loaded;
        } catch (RuntimeException | Error failed) {
            own.completeExceptionally(failed);
            throw failed;
        } finally {
            inflight.remove(roomId, own);
        }
    }

    private Optional<DetailsRow> fromSource(String roomId) {
        if (budget.tryStart() != RoomSourceBudget.Decision.ADMITTED) {
            // 详情页回源超预算时直接查库可能拖垮 DB，沿用与存在性一致的不可用语义由外层返回 503。
            throw new com.liveflow.core.room.service.RoomExistenceStore.Unavailable();
        }
        try {
            return Optional.ofNullable(rooms.findDetails(roomId));
        } finally {
            budget.finish();
        }
    }

    private static Optional<DetailsRow> await(CompletableFuture<Optional<DetailsRow>> future) {
        try {
            return future.get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new com.liveflow.core.room.service.RoomExistenceStore.Unavailable();
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof RuntimeException runtime) throw runtime;
            if (failed.getCause() instanceof Error error) throw error;
            throw new com.liveflow.core.room.service.RoomExistenceStore.Unavailable();
        }
    }
}
