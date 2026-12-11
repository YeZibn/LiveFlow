-- 房间弹幕历史表：Kafka 历史消费组将消息写入此表，消费位点由 Kafka 管理。
-- message_id 或房间序号重复时，按当前约定保留先写入的记录，不再插入。
CREATE TABLE room_messages (
    -- 数据库内部自增主键，不作为对外弹幕 ID。
    id BIGINT NOT NULL AUTO_INCREMENT,

    -- 服务端生成的标准 36 位弹幕 UUID；重复消费时用于防止同一消息重复保存。
    -- 按 ASCII 二进制规则比较，与房间 UUID 的存储方式保持一致。
    message_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,

    -- 房间对外 UUID，对应 Kafka 的 roomId 和 rooms.room_uuid。
    -- 直接保存事件中的 UUID，消费时无需转换为房间内部自增 ID。
    room_uuid CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,

    -- Redis 分配的房间内业务序号，用于排序和历史分页；允许出现缺口。
    -- 不同房间可以使用相同的序号。
    room_seq BIGINT NOT NULL,

    -- 发送者账号 ID，由服务端认证会话提供；当前不保存用户名快照。
    sender_user_id BIGINT NOT NULL,

    -- 已由业务层规范化和校验的正文，长度为 1～100 个 Unicode 码点。
    -- 表使用 utf8mb4，支持中文、Emoji 等字符。
    content VARCHAR(100) NOT NULL,

    -- 服务端创建弹幕对象的时间，并非 Kafka 确认时间或数据库落库时间。
    -- DATETIME 不含时区，应用写入和读取时统一使用 UTC，并统一到毫秒精度。
    created_at DATETIME(3) NOT NULL COMMENT 'UTC 弹幕创建时间',

    PRIMARY KEY (id),

    -- 同一弹幕消息只能保存一次，防止 Kafka 重复消费产生重复记录。
    UNIQUE KEY uk_room_messages_message_id (message_id),

    -- 同一房间内同一序号最多保存一条，同时支持按房间与序号查询历史。
    -- 若不同消息占用同一房间序号，保留先写入的记录。
    UNIQUE KEY uk_room_messages_room_seq (room_uuid, room_seq)
) ENGINE=InnoDB DEFAULT CHARACTER SET=utf8mb4;
