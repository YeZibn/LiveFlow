## ADDED Requirements

### Requirement: WebSocket 热点房间微批合并帧下发
服务端房间广播分发 MUST 支持可配置的微批合并窗口（`liveflow.room-messages.batch-window-millis`，默认 `80` 毫秒，`0` 表示关闭）与单批上限（`liveflow.room-messages.batch-max-size`，默认 `20` 条）。当合包开启且房间处于稀疏状态（待发缓冲为空且距上次推送已不少于窗口时长）时，新到达的首条弹幕 MUST 立即以既有 `{"type":"message", ...}` 单帧下发，不引入额外窗口等待；在窗口内连续到达的后续弹幕 MUST 进入房间待发缓冲，并在窗口到期或达到单批上限时立即合并刷出。单批仅有 1 条消息时 MUST 仍下发 `message` 单帧，包含 2 条及以上消息时 MUST 仅序列化一次并下发 `{"type":"messages","items":[...]}` 批量帧，其中 `items` 为非空数组且每项字段与 `message` 帧完全一致。房间退订、断开或停机时 MUST 清空尚未刷出的待发缓冲。

前端 WebSocket 接收解码 MUST 同时支持 `message` 单帧与 `messages` 批量帧；收到 `messages` 帧时 MUST 逐项校验 `items` 非空及各字段合法性，合法时按既有去重与 `roomSeq` 升序规则批量合并至当前列表，任一项非法时 MUST 视为无效帧并关闭连接触发恢复。

#### Scenario: 冷房稀疏弹幕零等待直发单帧
- **WHEN** 合包窗口设为 80 毫秒，房间此前超过 80 毫秒无弹幕推送，此时到达一条新弹幕
- **THEN** 服务端立即以 `{"type":"message", ...}` 单帧推送给在线成员，不等待 80 毫秒窗口

#### Scenario: 连续弹幕流合并为批量帧下发
- **WHEN** 同一房间在 80 毫秒窗口内连续到达多条弹幕，或在窗口内累计达到单批上限 20 条
- **THEN** 服务端将缓冲中的多条弹幕合并为单个 `{"type":"messages","items":[...]}` 批量帧一次性扇出，前端正确按序合并且无重复、无遗漏

#### Scenario: 关闭微批窗口退化为逐条直发
- **WHEN** `liveflow.room-messages.batch-window-millis` 配置为 `0`
- **THEN** 每条弹幕均直接以 `message` 单帧即时下发，不产生 `messages` 批量帧

#### Scenario: 前端拒绝畸形批量帧
- **WHEN** 客户端收到 `type` 为 `messages` 但 `items` 为空数组或包含非法字段的帧
- **THEN** 客户端将其判定为无效响应并关闭当前连接进入恢复流程
