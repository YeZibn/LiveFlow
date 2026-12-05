## Why

就绪后自动合并历史快照会覆盖已展示但尚未落库的实时弹幕，现有回看起点又可能跳过窗口中间已落库的记录。Redis 缺键后的估算式续号、回执分叉和消费线程退出也需要明确的恢复规则。

## What Changes

- 历史查询统一由观众主动上翻或点击查看历史触发。首次回看从 MySQL 建立首屏，后续沿数据库游标翻页。实时窗口最多保留实际收到的最新 50 条。
- **BREAKING** 房间 WebSocket 协议退役仅用于自动补拉的 `resync_required`。过渡版本的前端先停止据此发起查询，再协调下线服务端帧。
- Redis 持续分配房间序号。新房间由创建流程初始化，已有房间缺键或遇到状态回退风险时先停发号，核对已受理序号后再恢复。
- 回执 GET 和命中待确认预约的重复 POST 共用结果确认，已落库时返回同一条原消息。
- Kafka 广播和历史消费者在暂时性故障退出后按原消费组和位点恢复，并分别观察 worker 状态和分区积压。

## Capabilities

### New Capabilities

### Modified Capabilities

- `room-messages` 更新 WebSocket 恢复、主动回看、Redis 房间序号恢复、提交回执和三实例消费接管要求。

## Impact

- 涉及 Vue 房间弹幕面板、WebSocket 房间订阅回调、房间创建与 Redis 定序、发送回执和 Kafka 生命周期。
- 复用现有 HTTP 路径、历史游标、Kafka 主题、事件字段及 MySQL 历史表。Redis 异常恢复需要覆盖所有写入入口的停写隔离。
- 按主动回看与后台恢复分阶段发布和验收。 [已确认设计](../../../../docs/design/room-messages/v2/history-and-recovery.md)
