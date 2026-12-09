package com.liveflow.core.room.model;

import java.time.Instant;
import java.util.UUID;

/**
 * 已保存的房间，不包含 HTTP 或具体数据库访问对象。
 * @param id 数据库内部主键
 * @param roomId 对外使用的房间 UUID
 * @param ownerUserId 房主账号 ID
 * @param title 已校验并清理两端空白的标题
 * @param createdAt 房间创建时间
 */
public record Room(long id, UUID roomId, long ownerUserId, String title, Instant createdAt) {}
