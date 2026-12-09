-- 房间使用内部自增主键关联数据库记录，对外使用独立 UUID。
CREATE TABLE rooms (
    -- 数据库内部主键，不作为前端访问房间的标识。
    id BIGINT NOT NULL AUTO_INCREMENT,

    -- 标准 UUID 文本，按 ASCII 二进制规则比较。
    room_uuid CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,

    -- 房主账号 ID：创建时由服务端认证会话提供。
    owner_user_id BIGINT NOT NULL,

    -- 标题由业务层校验为单行文本，去除两端空白后为 1～40 个 Unicode 码点。
    title VARCHAR(40) NOT NULL,

    -- DATETIME 本身不包含时区，应用插入时使用 UTC；精确到毫秒。
    created_at DATETIME(3) NOT NULL COMMENT 'UTC 创建时间',

    PRIMARY KEY (id),
    -- UUID 只对应一个房间。
    UNIQUE KEY uk_rooms_room_uuid (room_uuid),
    -- 数据库约束保证一个账号最多拥有一个房间，包括并发创建场景。
    UNIQUE KEY uk_rooms_owner_user_id (owner_user_id),
    -- 房主必须存在；拥有房间的账号不能被直接删除。
    CONSTRAINT fk_rooms_owner_user
        FOREIGN KEY (owner_user_id) REFERENCES users (id) ON DELETE RESTRICT
) ENGINE=InnoDB DEFAULT CHARACTER SET=utf8mb4;
