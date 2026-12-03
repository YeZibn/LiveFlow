## MODIFIED Requirements

### Requirement: 已创建直播间目录

系统 MUST 提供 `GET /api/v1/rooms`，要求能够通过 Session Cookie 鉴权的当前会话及匹配的页面会话标识。成功 MUST 返回 `200`、`Cache-Control: no-store` 和 JSON `{items, nextCursor}`。每项 MUST 包含 `roomId`、`title`、`ownerName`、`createdAt`、`isMine`。`roomId` 为房间标准小写 UUID v4，`createdAt` 为带三位小数秒的 UTC ISO 8601 字符串，`isMine` 由认证账号与房主归属比较得到。房主有昵称时 MUST 使用昵称，无资料或昵称为空时 MUST 使用保留原拼写的登录用户名。所有已创建房间均可读取，包括本人房间。响应 MUST 隐藏内部账号 ID。

#### Scenario: 读取本人和其他账号的房间

- **WHEN** 有效登录用户读取列表，数据库中同时存在本人和其他账号的房间
- **THEN** 两类房间按同一顺序返回，仅本人房间的 `isMine` 为 `true`，有昵称和无昵称的房主分别返回昵称和原拼写用户名

#### Scenario: 鉴权和存储故障

- **WHEN** 列表请求的凭证无效，或有效会话查询时房间存储暂不可用
- **THEN** 凭证无效按认证契约拒绝，房间读取故障返回 `503 ROOM_SERVICE_UNAVAILABLE`
