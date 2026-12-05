# 直播间弹幕 V2 接口设计

## 公共约定

HTTP 使用同源 Session Cookie 和页面会话标识，POST 继续校验 CSRF。目标房间使用标准小写 UUID v4。服务端从安全上下文获取账号和会话。成功与错误响应携带 `Cache-Control: no-store`。弹幕时间为 UTC ISO 8601，固定三位小数秒；正整数序号使用规范十进制字符串，初始游标和水位可以为 `"0"`。Vue 用整数比较语义处理序号。 [房间要求](../../room/api.md#查询房间详情) · [鉴权约定](../../auth/api.md#公共约定)

| 方法和路径 | 用途 | 成功结果 |
| --- | --- | --- |
| `POST /api/v1/rooms/{roomId}/ws-ticket` | 为当前会话签发一次性连接 Ticket | `200`，`ticket` 与 `expiresIn` |
| `POST /api/v1/rooms/{roomId}/messages` | 单次提交弹幕 | `202`，提交已获得 Kafka 写入确认 |
| `GET /api/v1/rooms/{roomId}/messages/submissions/{submissionId}` | 查询本人当前会话的提交结果 | `200`，当前可见回执 |
| `GET /api/v1/rooms/{roomId}/messages` | 读取最近历史、向上翻页或按序号范围补拉 | `200`，当前快照内的历史页 |
| `/ws/rooms` | 首帧 Ticket 鉴权，实时接收和同步通知 | `ready` 确认就绪 |

Ticket 请求、响应、30 秒有效期沿用当前协议。客户端每次连线重新申请。 [现有 Ticket HTTP 契约](../api.md#申请接收票据) · [票据存储](../storage.md#redis-ticket)

### 房间存在性判定

Ticket 签发、WebSocket 兑票、新弹幕发送和历史查询，通过鉴权和 UUID 校验后共用房间存在性判断。签发先确认房间，再写 Ticket。兑票仍先原子消费 Ticket、核对会话，再确认绑定的房间。发送先读取已有预约，新预约在房间检查通过后才继续。历史先确认房间，再进入 MySQL 历史快照。回执继续按账号、会话、房间和提交标识查询。 [缓存与回源规则](../../room/storage.md)

| 房间检查结果 | HTTP | WebSocket 首帧处理 |
| --- | --- | --- |
| 确认存在 | 继续当前操作 | 等待订阅就绪并发送 `ready` |
| 确认不存在 | `404 ROOM_NOT_FOUND` | 发送 `ROOM_NOT_FOUND` 错误，使用关闭码 `1008`。 |
| 回源额度耗尽、等待超时或依赖故障 | `503 ROOM_MESSAGES_UNAVAILABLE` | 发送 `ROOM_MESSAGES_UNAVAILABLE` 错误，使用关闭码 `1011`。再次连接申请新 Ticket。 |

发送在房间检查处结束时，尚未建立预约、占用账号冷却或发布 Kafka 消息。本机回源容量拒绝和回填等待超时归还熔断许可，跳过有效结果统计。实际 MySQL 故障继续计入发送依赖失败。发出的 `503` 沿用现有错误正文。 [发送熔断](../../resilience/design.md#发送熔断) · [HTTP 错误](#http-错误)

## 发送弹幕

请求只接受 `clientMessageId` 与 `content` 两个字符串，无查询参数。客户端为新提交生成小写 UUID v4。正文沿用 V1 的单行文本规则，校验原始字符后去除首尾 Unicode 空白，保留内部空白，长度为 1–100 个码点。重复键、未知字段和无效 JSON 均拒绝。 [输入约定](../api.md#发送弹幕)

```json
{
  "clientMessageId": "1c3d6dfa-58a1-42a3-9141-478c35dad5bf",
  "content": "LiveFlow"
}
```

`202 Accepted` 带 `Location` 响应头，指向 `/api/v1/rooms/{roomId}/messages/submissions/{submissionId}`。响应使用下表字段。入口在 Broker 确认写入 `accepted` 主题后即锁定正式消息 ID 与房间序号，同标识同正文的重复请求直接幂等读回原 `202`。 [Kafka 写入确认](event-contract.md#生产和确认) · [HTTP 202 语义](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.3.3)

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `submissionId` | string | 预约公开 UUID，也是不确定态回执查询标识。 |
| `status` | string | 固定为 `accepted`，表示已完成定序并获得 Kafka Broker 写入确认。 |
| `messageId` | string | 正式弹幕的全局唯一 UUID v4。 |
| `roomSeq` | string | 房间内递增的正整数序号（规范十进制字符串）。 |
| `sentAt` | string | 正式受理的 UTC 时间（三位小数秒 ISO 8601）。 |
| `receiptExpiresAt` | string | UTC 时间，首次 Redis 许可后 30 分钟。 |

```json
{
  "submissionId": "4154ce3d-d846-4bd5-8fa9-a79b156a11ed",
  "status": "accepted",
  "messageId": "967b8ca4-0d7d-4656-b0aa-3dfaec51589e",
  "roomSeq": "41",
  "sentAt": "2026-11-24T08:30:00.123Z",
  "receiptExpiresAt": "2026-11-24T09:00:00.000Z"
}
```

鉴权和输入通过后，依次检查发送熔断许可、既有预约、房间存在性与发送者显示名，并在进入 Redis 预约前预占本机 Producer 并发名额。若在消息未进入 Kafka 前（如定序失败、名额已满或本机停写）失败，服务端回滚本次预约与冷却并返回 `503 ROOM_MESSAGES_UNAVAILABLE`。 [发送熔断](../../resilience/design.md#发送熔断) · [账号冷却](../../resilience/api.md)

### 发送交互

- 用户点击发送后冻结本次正文和客户端标识。一轮操作最多发出一次 POST，提交期间禁用重复点击。会话失效或切换时结束本次操作，页面不会自动重发该 POST。
- 收到 `429` 时保留输入，按 `Retry-After` 显示账号冷却。已知当前提交未发往 Kafka（`503 ROOM_MESSAGES_UNAVAILABLE`）时提示「弹幕暂未发送」并保留草稿。用户主动发起新的提交时生成新的客户端标识。
- 收到 `202 Accepted`（`status: "accepted"`）即直接确认发送成功，**不再常规轮询回执接口**。结果未知（`503 MESSAGE_SUBMISSION_UNKNOWN`）时显示「发送结果未确认，消息可能已送达」，保留独立正文快照并在服务端返回 `submissionId` 时提供 GET 回执查询。

## 查询提交回执

`submissionId` 为标准小写 UUID v4。接口只查询当前认证账号、会话和房间的提交结果，主要用于 `MESSAGE_SUBMISSION_UNKNOWN` 等不确定态兜底。

请求可落到任意实例。服务端先读取 Redis 中该作用域的回执记录：命中 `accepted` 直接返回；若状态仍为 `pending`（例如 Broker 确认后 Redis 写回失败或进程崩溃），则使用记录中的 `messageId` 反查 MySQL `room_messages` 唯一索引，若已落库则返回 `accepted` 并尽力回写 Redis；查无记录或尚未落库时返回 `unconfirmed`（同时避免透露其他会话的提交）。Redis 或兜底查询依赖不可用时返回 `503 ROOM_MESSAGES_UNAVAILABLE`。 [回执索引与兜底](storage.md#回执索引与兜底)

| `status` | 字段 |
| --- | --- |
| `accepted` | `submissionId`、`status`、`messageId`、`roomSeq`、`sentAt` |
| `unconfirmed` | `submissionId`、`status` |

```json
{
  "submissionId": "4154ce3d-d846-4bd5-8fa9-a79b156a11ed",
  "status": "accepted",
  "messageId": "967b8ca4-0d7d-4656-b0aa-3dfaec51589e",
  "roomSeq": "41",
  "sentAt": "2026-11-24T08:30:00.123Z"
}
```

仅在 `MESSAGE_SUBMISSION_UNKNOWN` 且附带 `submissionId` 时，前端提供回执查询（支持退避轮询与手动查询），到达回执截止、离开房间或会话切换时停止追踪。

已命中相同正文的待确认预约时，重复 POST 使用同一确认规则。读到已确认回执或对应已落库记录时返回原 `202` 和原查询期限。未确认或确认依赖不可用时，重复 POST 保留 `MESSAGE_SUBMISSION_UNKNOWN`，并附原查询信息。

## 查询历史

`GET /api/v1/rooms/{roomId}/messages` 要求有效 Session Cookie 和匹配的页面会话标识。路径中的 `roomId` 使用标准小写 UUID v4。响应携带 `Cache-Control: no-store`。每个查询参数只允许出现一次。

| 参数 | 类型与范围 | 语义 |
| --- | --- | --- |
| `limit` | 整数 1–100，缺省 100 | 本页条数 |
| `beforeSeq` | 可选，正整数的十进制字符串 | 向上翻页，只读取严格小于该序号的记录。与 `afterSeq`、`throughSeq` 互斥 |
| `afterSeq` | 可选，非负整数的十进制字符串 | 范围补拉，只读取严格大于该序号的记录。与 `beforeSeq` 互斥 |
| `throughSeq` | 可选，非负整数的十进制字符串 | 仅用于范围补拉，取值大于或等于 `afterSeq`。缺省时使用最大落库序号 |

序号参数上限为 `9223372036854775806`。未知参数、重复参数、非规范序号、越界或不合法组合返回 `400 INVALID_REQUEST`。三种模式均只读取该房间已落库且仍在保留期内的记录，`items` 均按 `roomSeq` 升序返回。 [查询 SQL](database.md#历史查询和分页)

| 模式 | 取页规则 |
| --- | --- |
| 最近页 | 省略 `beforeSeq` 和 `afterSeq`，取序号最大的至多 `limit` 条 |
| 向上翻页 | 指定 `beforeSeq`，从 `roomSeq < beforeSeq` 的记录中取序号最大的至多 `limit` 条 |
| 范围补拉 | 指定 `afterSeq`，从 `afterSeq < roomSeq <= 响应 throughSeq` 的记录中取序号最小的至多 `limit` 条 |

| 响应字段 | 语义 |
| --- | --- |
| `items` | 升序的历史弹幕，可为空数组 |
| `latestStoredSeq` | 十进制字符串。本次快照中已经成功落库的最大序号。房间从未写入时为 `"0"`，清理后仍保留该值 |
| `throughSeq` | 十进制字符串。范围补拉指定上限时取该上限与 `latestStoredSeq` 的较小值，其余情况等于 `latestStoredSeq`。向上页另受请求的排他 `beforeSeq` 约束 |
| `nextBeforeSeq` | 可空十进制字符串。最近页或向上页还有更早记录时，值为本页第一条实际记录的序号。空页、已无更早记录或处于范围补拉模式时为 `null` |
| `nextAfterSeq` | 可空十进制字符串。范围补拉还有较新记录时，值为本页最后一条实际记录的序号。空页、已读完或处于其他模式时为 `null` |

向上分页继续时，将上一页的 `nextBeforeSeq` 作为下一次 `beforeSeq`。游标只用于比较序号，即使该序号对应的行已过期或缺失，查询仍返回剩余可读记录。`beforeSeq=1` 或可读范围为空时返回 `200`、空数组和 `nextBeforeSeq: null`。

范围补拉继续时，将上一页的 `nextAfterSeq` 作为 `afterSeq`，沿用返回的 `throughSeq`。`afterSeq` 达到或超过实际读取上限时，返回 `200`、空数组和 `nextAfterSeq: null`。两种游标都只限定序号范围，每次请求都读取当时的 MySQL 快照。落在已读范围内的迟到记录需要重新读到该范围才会覆盖。

三实例从共享 MySQL 读取同一房间的已提交快照。消费者交接、普通积压或缺号时返回当前可读页。持久历史分区故障或历史依赖不可用时返回 `503 ROOM_MESSAGES_UNAVAILABLE`，客户端保留当前列表并按恢复规则处理。序号缺口及单条写入冲突继续返回 `200`。 [历史快照与阻断](database.md#历史查询和分页)

客户端以 `afterSeq=100&throughSeq=103` 请求时，即使 101 和 102 尚未入库，仍可读到已落库的 103。

```json
{
  "items": [
    {
      "roomSeq": "103",
      "messageId": "967b8ca4-0d7d-4656-b0aa-3dfaec51589e",
      "senderName": "小叶",
      "content": "LiveFlow",
      "sentAt": "2026-11-24T08:30:00.123Z"
    }
  ],
  "latestStoredSeq": "103",
  "throughSeq": "103",
  "nextBeforeSeq": null,
  "nextAfterSeq": null
}
```

向上翻页示例。房间在保留期内有序号 `1` 到 `200` 的消息。最近页返回 `101–200`、`nextBeforeSeq: "101"`。随后 `?beforeSeq=101&limit=100` 返回 `1–100`、`nextBeforeSeq: null`，两页的 `throughSeq` 都为 `"200"`。

三实例部署时，先让所有可能接收历史请求的后端实例支持 `beforeSeq`，再发布启用向上分页的前端。新响应保留既有字段及其含义，旧前端可以继续读取最近页。

## WebSocket 接收协议

生产使用同源 `wss`，本地单实例使用 Vite 代理。三实例通过同源代理签发 Ticket 和建立 WebSocket，两次请求可以落在不同实例。验票后等待房间订阅就绪，先排入 `ready` 再允许后续实时帧。连接沿用来源校验、心跳及当前会话复查。 [V1 连接和首帧](../api.md#websocket-接收协议) · [房间订阅](storage.md#房间频道与订阅)

| 帧 | 方向 | 字段与处理 |
| --- | --- | --- |
| `auth` | 客户端 → 服务端 | 首帧，含 `ticket` |
| `ready` | 服务端 → 客户端 | 含 `roomId`，当前连接开始接收实时帧 |
| `message` / `messages` | 服务端 → 客户端 | 附带全部公开弹幕字段（单条 `message` 或微批 `messages`） |
| `error` | 服务端 → 客户端 | 含 `code` 和 `message`，适用时随后关闭连接 |

```json
{
  "type": "message",
  "roomSeq": "41",
  "messageId": "967b8ca4-0d7d-4656-b0aa-3dfaec51589e",
  "senderName": "小叶",
  "content": "LiveFlow",
  "sentAt": "2026-11-24T08:30:00.123Z"
}
```

Redis 重订阅完成后继续向已就绪连接下发新发布的实时帧。滚动发布期间，前端可以识别旧版 `resync_required`，保持零历史查询。

## 弹幕数据

| 字段 | 约定 |
| --- | --- |
| `roomSeq` | 房间内独立的正整数序号（Redis 入口定序），供实时展示排序和历史查询 |
| `messageId` | 发送入口首次预约时生成的标准小写 UUID v4 |
| `senderName` | 消息中的显示名快照，有昵称时用昵称，缺省时保留原账号拼写 |
| `content` | 服务端规范化的纯文本 |
| `sentAt` | 受理时间，页面用本地时区格式化为 `HH:mm:ss` |

## HTTP 错误

错误正文使用 `code`、`message`。

| HTTP | 错误码 | 行为 |
| --- | --- | --- |
| `400` | `INVALID_REQUEST` | 房间、提交标识、正文或查询参数格式无效 |
| `401`、`403` | 沿用认证及 CSRF 错误 | 发送遇到凭证错误时结束本次操作 |
| `404` | `ROOM_NOT_FOUND` | 目标房间不存在 |
| `409` | `MESSAGE_ID_CONFLICT` | 相同提交标识已绑定不同正文 |
| `429` | `MESSAGE_RATE_LIMITED` | 额度用尽，返回整数秒 `Retry-After` |
| `503` | `AUTH_SERVICE_UNAVAILABLE` | 当前会话无法确认 |
| `503` | `ROOM_MESSAGES_UNAVAILABLE` | 发送因熔断、依赖故障、本机停写或并发名额拒绝在进入 Kafka 前停止（定序或同步发送失败时已回滚预约与冷却）。回执和历史读取各自不可用时也使用此码 |
| `503` | `MESSAGE_SUBMISSION_UNKNOWN` | Kafka 提交结果未知，或同一绑定仍待确认。当前会话的预约已知时，响应体同时附 `submissionId` 与 `receiptExpiresAt` |

发送 `503` 不附 `Retry-After`。HTTP 超时、连接中断或来源不明确的网关响应按结果未知处理。`202` 表示 Kafka 已受理。 [提交绑定](storage.md#账号额度和提交绑定)

结果未知且可查询时的 `503` 响应体示例。无法确定预约时只返回 `code` 和 `message`。

```json
{
  "code": "MESSAGE_SUBMISSION_UNKNOWN",
  "message": "发送结果未确认，消息可能已送达",
  "submissionId": "4154ce3d-d846-4bd5-8fa9-a79b156a11ed",
  "receiptExpiresAt": "2026-11-24T09:00:00.000Z"
}
```

## 前端合并与恢复

新进房、刷新从空实时窗口开始。同页同会话断线重连使用新 Ticket，保留实时窗口和正在进行的回看。网关恢复订阅后继续下发可用弹幕。连接就绪、重连、恢复订阅、背压和缺号的自动历史 GET 次数均为零。

实时窗口按 `messageId` 和 `roomSeq` 去重，按序号保留实际收到的最新 50 条。主动上翻或点击「查看历史」后才读取 MySQL。历史返回的记录进入回看列表，实时窗口继续独立接收。 [完整链路](history-and-recovery.md)

### 向上加载更早的弹幕

1. 用户上翻到顶部加载区或使用「查看历史」入口时，记录阅读锚点和当前窗口最高序号。最高序号为 `102` 时，首屏用 `beforeSeq=103` 读取；实时列表为空或最高序号达到协议上限时读最近页。历史首屏可包含窗口中间已落库的迟到项。
2. 首屏使用数据库的持久记录，后续请求使用最后成功应用的 `nextBeforeSeq`。同次回看最多一个请求在途。加载后按消息 ID、相同序号或最接近的序号恢复位置，程序调整滚动时保留请求计数。查询失败时保留当前内容和原请求参数，供主动重试。空游标结束本次向上分页。
3. 回看期间，高于回看上界的实时弹幕更新后台窗口及「查看新消息」提示。点击「查看新消息」或「回到最新」释放本次回看列表。换房、换会话、卸载或退出回看会使旧响应失效。
