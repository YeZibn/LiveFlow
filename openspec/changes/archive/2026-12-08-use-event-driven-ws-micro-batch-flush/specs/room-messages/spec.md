## MODIFIED Requirements

### Requirement: WebSocket 热点房间微批合并帧下发

服务端房间广播分发 MUST 支持借鉴 Kafka Producer 模型的房间级微批合并机制，通过可配置的时间窗口（`liveflow.room-messages.batch-window-millis`，默认 `80` 毫秒，`0` 表示关闭）、单批条数上限（`liveflow.room-messages.batch-max-size`，默认 `20` 条）与单批字节上限（`liveflow.room-messages.batch-max-bytes`，默认 `16384` 字节）统一触发刷出。当微批窗口大于 `0` 时，新到达的弹幕 MUST 统一进入房间待发缓冲；仅在缓冲由空变非空且未立即触达条数或字节上限时，系统 MUST 为该批次调度一次精确延时为 `batch-window-millis` 的事件驱动刷出任务（后续到达的消息不得重置或延长该期限），不依赖固定周期全局轮询。当满足缓冲条数达到条数上限、累计估算字节达到字节上限，或精确延时窗口到期任一条件时，系统 MUST 立即合并刷出，并在提前刷出时取消尚未触发的延时任务，防止同一批次重复刷出。单批仅有 1 条消息时 MUST 仍下发 `{"type":"message", ...}` 单帧，包含 2 条及以上消息时 MUST 仅序列化一次并下发 `{"type":"messages","items":[...]}` 批量帧，其中 `items` 为非空数组且每项字段与 `message` 帧完全一致。房间退订、断开或停机时 MUST 清空尚未刷出的待发缓冲与字节计数并取消待触发刷出任务。

前端 WebSocket 接收解码 MUST 同时支持 `message` 单帧与 `messages` 批量帧；收到 `messages` 帧时 MUST 逐项校验 `items` 非空及各字段合法性，合法时按既有去重与 `roomSeq` 升序规则批量合并至当前列表，任一项非法时 MUST 视为无效帧并关闭连接触发恢复。

#### Scenario: 窗口到期自动精确刷出单条或多条消息

- **WHEN** 微批窗口设为 45 毫秒，同一房间在窗口内到达 1 条或陆续到达多条弹幕且未达容量上限
- **THEN** 无需外部周期轮询，精确延时窗口到期后自动刷出；仅有 1 条时下发 `message` 单帧，有多条时按首条入队时间到期合并为单个 `messages` 批量帧一次性扇出

#### Scenario: 达到条数上限或字节上限提前刷出并取消旧定时任务

- **WHEN** 同一房间在窗口尚未到期前累计条数达到 `batch-max-size` 或累计字节达到 `batch-max-bytes`
- **THEN** 服务端不等窗口到期即刻合并为 `messages` 批量帧扇出，重置缓冲与计数并取消已调度的延时任务，原窗口到期时刻不会产生重复或空刷出

#### Scenario: 关闭微批窗口退化为逐条直发

- **WHEN** `liveflow.room-messages.batch-window-millis` 配置为 `0`
- **THEN** 每条弹幕均直接以 `message` 单帧即时下发，不产生 `messages` 批量帧且不调度延时刷出任务

#### Scenario: 前端拒绝畸形批量帧

- **WHEN** 客户端收到 `type` 为 `messages` 但 `items` 为空数组或包含非法字段的帧
- **THEN** 客户端将其判定为无效响应并关闭当前连接进入恢复流程
