## MODIFIED Requirements

### Requirement: 发送弹幕及短期去重

系统 MUST 提供 `POST /api/v1/rooms/{roomId}/messages`。写请求要求有效 Session Cookie、匹配的页面会话标识、CSRF 和存在的房间，JSON 正文只接受标准小写 UUID v4 的 `clientMessageId` 和字符串 `content`。原始正文拒绝控制字符、行段分隔符和未配对代理项，去除首尾 Unicode 空白后为 1–100 个码点。系统 MUST 在进入 Redis 预约前检查发送熔断、停写标志并预占本机生产者并发名额；单实例在途并发名额上限 MUST 支持通过 `liveflow.room-messages.v2.max-in-flight` 配置（默认 `1024`，须为正整数，非正数配置在启动阶段拒绝）。确认正式事件已获得 Kafka Broker 持久化写入后，系统 MUST 返回不可缓存的 `202`、`Location` 和 `{submissionId,status,messageId,roomSeq,sentAt,receiptExpiresAt}`，其中 `status` 固定为 `accepted`，回执查询期限自首次预约许可起为 30 分钟。

系统 MUST 按认证账号共享冷却，默认两次新预约获准至少间隔 10 秒，覆盖不同房间、标签页和登录会话。冷却从新预约首次获准起算。冷却内拒绝的新提交不创建预约、不延长冷却。新预约在有效 Redis 绑定内只授予一次发布许可，按会话、房间 UUID 和客户端标识判重。通过发送准入后，同标识异文先于冷却裁决并返回 `409 MESSAGE_ID_CONFLICT`，同正文的已确认请求幂等返回原 `202`（含原 `messageId`、`roomSeq`、`sentAt`），待确认请求 MUST 使用与回执 GET 相同的结果确认规则。查到已确认回执或对应的已落库消息时返回原 `202`，沿用原 `submissionId`、`messageId`、`roomSeq`、`sentAt` 与 `receiptExpiresAt`。未确认时或确认依赖发生故障时，已命中待确认预约的重复 POST MUST 返回 `503 MESSAGE_SUBMISSION_UNKNOWN` 及原预约的查询信息。重复到达不授予新的发布许可、不延长冷却。新提交从认证账号取得显示名，账号不存在时按会话失效处理。资料查询故障在预约前返回 `503 ROOM_MESSAGES_UNAVAILABLE`。

若在消息确定未交给 Kafka 发送前发生同步失败（如房间定序依赖失败、事件序列化失败或本机停写），系统 MUST 原子回滚本次预约、回执占位与账号冷却，返回 `503 ROOM_MESSAGES_UNAVAILABLE`，允许用户立即重试。Kafka 异步写入结果无法确认、HTTP 等待超时或相同提交仍待确认时，系统 MUST 返回不可缓存的 `503 MESSAGE_SUBMISSION_UNKNOWN`（不回滚冷却与预约）。在当前作用域预约已知时，错误响应 MUST 同时包含 `submissionId` 和 `receiptExpiresAt`，供通过 GET 读取回执；预约未知时沿用 `code` 和 `message`。发送 `503` 不附 `Retry-After`。

#### Scenario: 接受有效提交

- **WHEN** 有效会话在现有房间提交合法正文且账号额度充足，断路器与并发名额放行
- **THEN** 入口完成预约、房间定序并获得 Kafka Broker 确认后返回 `202` 和回执地址，响应直接包含 `status: "accepted"`、`submissionId`、`messageId`、`roomSeq`、`sentAt` 和 `receiptExpiresAt`

#### Scenario: 并发重复请求和正文冲突

- **WHEN** 绑定有效期内并发到达同标识同正文的请求，或已有标识再次携带不同的规范化正文
- **THEN** 同一预约只获得一次发布许可、只占一次冷却；已确认时读回原 `202` 及相同 `messageId`/`roomSeq`，待确认时仅确认原提交的结果，异文返回 `409 MESSAGE_ID_CONFLICT`，均不生成额外正式事件

#### Scenario: 账号共享发送额度

- **WHEN** 同账号在冷却期间通过其他标签页、房间或替换后的登录会话提交新标识
- **THEN** 返回不可缓存的 `429 MESSAGE_RATE_LIMITED` 和向上取整、最少为 1 的整数秒 `Retry-After`，不创建新预约也不延长冷却

#### Scenario: 账号冷却并发和到期边界

- **WHEN** 同账号的两个新标识在无冷却时并发提交，随后在首个预约获准后 9,999 毫秒及 10,000 毫秒分别提交新标识
- **THEN** 并发请求最多创建一个预约，前一时刻拒绝新预约，后一时刻允许满足其他条件的新请求获得预约

#### Scenario: 拒绝无效或无法受理的请求

- **WHEN** 请求输入、认证或 CSRF 无效，发送获准后发现房间不存在，或本机停写/并发名额耗尽
- **THEN** 按约定返回相应的 `400`、认证错误、`404` 或 `503 ROOM_MESSAGES_UNAVAILABLE`，未创建预约也不占用冷却

#### Scenario: 配置化单实例在途并发上限与非法配置校验

- **WHEN** `liveflow.room-messages.v2.max-in-flight` 采用默认值 `1024` 或配置为指定正整数 `N`，且本机已有 `N` 条未确认发送在途
- **THEN** 第 `N + 1` 条发送在进入 Redis 预约前被非阻塞拒绝并返回 `503 ROOM_MESSAGES_UNAVAILABLE`；任意在途发送完成并释放名额后后续请求可继续获准；若配置为 `0` 或负数，应用启动阶段拒绝初始化

#### Scenario: 预约后未进 Kafka 前同步失败自动回滚

- **WHEN** 预约已建立，但随后的房间定序失败或序列化异常导致消息未交给 Kafka 发送
- **THEN** 系统原子回滚本次预约、回执占位与账号冷却并返回 `503 ROOM_MESSAGES_UNAVAILABLE`，用户可立即以相同或新 `clientMessageId` 重试，重试按当前入口依赖状态重新判定

#### Scenario: 资料读取故障时取得已知入队结果

- **WHEN** 发送准入开放且原预约已确认入队，资料存储故障期间收到同一作用域内的相同标识和正文
- **THEN** 服务端返回原 `202` 预约信息，本次不再次计入额度
