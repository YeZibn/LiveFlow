package com.liveflow.core.room.policy;

import java.util.UUID;

/** 房间对外标识格式规则：使用标准小写 UUID v4。 */
public final class RoomIdPolicy {
    /** 仅提供静态规则，无需创建持有状态的实例。 */
    private RoomIdPolicy() {}

    /**
     * 将客户端提交的房间标识解析为 UUID。
     *
     * <p>只校验格式、版本和变体；格式正确不代表房间存在或用户有访问权限。
     * @param value 客户端提交的房间 ID，不做去空白或大小写转换
     * @return 解析后的 UUID
     * @throws IllegalArgumentException 缺失或不符合标准小写 UUID v4 格式
     */
    public static UUID parse(String value) {
        if (value == null) {
            throw new IllegalArgumentException("房间 ID 格式无效");
        }
        UUID parsed = UUID.fromString(value);
        // 规范字符串比较也拒绝 UUID.fromString 可能接受的简写形式。
        if (!parsed.toString().equals(value) || parsed.version() != 4 || parsed.variant() != 2) {
            throw new IllegalArgumentException("房间 ID 格式无效");
        }
        return parsed;
    }
}
