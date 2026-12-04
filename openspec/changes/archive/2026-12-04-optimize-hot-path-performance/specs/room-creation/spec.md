## ADDED Requirements

### Requirement: 房间详情共享缓存与降级
启用共享房间缓存（`liveflow.rooms.cache.enabled=true`）后，`GET /api/v1/rooms/{roomId}` MUST 优先从共享缓存读取房间详情（含标题、房主显示名与创建时间），并对不存在的房间 UUID 写入短期负缓存。同机对同一缺失房间 UUID 的并发详情查询 MUST 合并回源并受回源预算约束；缓存组件发生故障或处于旁路模式时，系统 MUST 自动降级直查主存储。房间创建事务提交成功后 MUST 尽力预热房间详情缓存；房主更新个人资料提交成功后 MUST 尽力失效其本人房间的详情缓存。

#### Scenario: 命中共享缓存返回房间详情
- **WHEN** 启用共享房间缓存且目标房间详情已在缓存中
- **THEN** `GET /api/v1/rooms/{roomId}` 直接返回 `200` 及完整房间详情，不访问 MySQL

#### Scenario: 房间不存在命中负缓存
- **WHEN** 启用共享房间缓存且查询一个不存在的合法房间 UUID
- **THEN** 首次回源确认不存在后写入短期负缓存并返回 `404 ROOM_NOT_FOUND`，负缓存有效期内重复查询直接返回 `404`

#### Scenario: 房主修改昵称后失效房间详情缓存
- **WHEN** 房主更新个人昵称并保存成功
- **THEN** 系统尽力失效该房主所属房间的详情缓存，后续读取重新加载包含新昵称的房间详情

#### Scenario: 缓存故障时降级直查数据库
- **WHEN** 共享房间缓存不可用但 MySQL 正常
- **THEN** `GET /api/v1/rooms/{roomId}` 自动降级直查 MySQL 并正常返回 `200` 或 `404`
