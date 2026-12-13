package com.liveflow.core.room.service;

import com.liveflow.core.room.model.Room;
import com.liveflow.core.room.persistence.RoomRepository;
import com.liveflow.core.room.policy.RoomTitlePolicy;
import java.util.Objects;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

/** 房间用例：校验创建输入、生成对外标识并调用房间仓储。 */
@Service
@Profile("mysql")
public class RoomService {
    /** 房间持久化与查询入口。 */
    private final RoomRepository roomRepository;

    /** @param roomRepository 房间持久化仓储 */
    public RoomService(RoomRepository roomRepository) {
        this.roomRepository = Objects.requireNonNull(roomRepository, "房间仓储不能为空");
    }

    /**
     * 为已认证的账号创建房间。
     *
     * <p>调用方必须从可信认证会话取得房主 ID，不能使用客户端指定的 ID。
     * 标题通过校验后才生成房间标识和访问存储；同一房主的并发创建由数据库唯一约束裁决。
     *
     * @param ownerUserId 已认证的房主账号 ID
     * @param rawTitle 用户输入的原始标题
     * @return 数据库确认保存并回读的房间
     * @throws IllegalArgumentException 房主账号 ID 不为正数
     * @throws com.liveflow.core.room.exception.RoomFailure 标题无效或仓储创建失败
     */
    public Room create(long ownerUserId, String rawTitle) {
        if (ownerUserId <= 0) {
            throw new IllegalArgumentException("房主账号 ID 必须大于 0");
        }
        String title = RoomTitlePolicy.normalize(rawTitle);
        UUID roomId = UUID.randomUUID();
        // UUID 冲突及房主已有房间均由仓储明确报告；当前不自动重试。
        return roomRepository.create(roomId, ownerUserId, title);
    }

    /**
     * 根据房间 UUID 查询已保存的房间。
     * @param roomId 对外房间 UUID
     * @return 房间存在时返回房间，否则返回 null
     * @throws NullPointerException 房间 ID 为 null
     * @throws com.liveflow.core.room.exception.RoomFailure 存储不可用或数据无法还原
     */
    public Room findByRoomId(UUID roomId) {
        return roomRepository.findByRoomId(Objects.requireNonNull(roomId, "房间 ID 不能为空"));
    }
}
