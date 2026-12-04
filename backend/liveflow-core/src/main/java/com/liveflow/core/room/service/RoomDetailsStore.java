package com.liveflow.core.room.service;

import com.liveflow.core.room.mapper.RoomMapper;
import java.util.Optional;

/** 读取与维护房间详情共享缓存，未启用或缓存异常时透明降级至 MySQL。 */
public interface RoomDetailsStore {

    /**
     * 仅走 MySQL 的直连实现，供单元测试或无缓存场景复用。
     * @param mapper 房间数据访问 Mapper
     * @return 不经过外部缓存的详情存储
     */
    static RoomDetailsStore direct(RoomMapper mapper) {
        return new RoomDetailsStore() {
            @Override
            public Optional<RoomMapper.DetailsRow> find(String roomId) {
                return Optional.ofNullable(mapper.findDetails(roomId));
            }

            @Override
            public void warm(RoomMapper.DetailsRow details) {}

            @Override
            public void evict(String roomId) {}

            @Override
            public void evictByOwner(long ownerUserId) {}
        };
    }

    /**
     * 按房间 UUID 查询公开详情。
     * @param roomId 已校验的规范房间 UUID
     * @return 房间详情，不存在时为空
     */
    Optional<RoomMapper.DetailsRow> find(String roomId);

    /**
     * 在房间创建事务提交后尽力预热详情缓存。
     * @param details 已提交的房间详情
     */
    void warm(RoomMapper.DetailsRow details);

    /**
     * 尽力失效指定房间的详情缓存。
     * @param roomId 规范房间 UUID
     */
    void evict(String roomId);

    /**
     * 房主修改资料后尽力失效其所属房间的详情缓存。
     * @param ownerUserId 房主账号 ID
     */
    void evictByOwner(long ownerUserId);
}
