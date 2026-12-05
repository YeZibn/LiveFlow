import { ApiRequestError, requestJson } from '../api/requestJson'

/** 历史和 WebSocket 共用的公开消息。序号在线上传输时始终为字符串。 */
export interface RoomMessage {
  roomSeq: string
  messageId: string
  senderName: string
  content: string
  sentAt: string
}

type RoomFrame =
  | (RoomMessage & { type: 'message' })
  | { type: 'messages'; items: RoomMessage[] }
  | { type: 'ready' | 'resync_required'; roomId: string }
  | { type: 'error'; code: string; message: string }

interface TicketResponse { ticket: string; expiresIn: number }

/** 可用于读取终态的原预约及期限。 */
export interface SubmissionReceiptReference {
  submissionId: string
  receiptExpiresAt: string
}

export interface QueuedSubmission extends SubmissionReceiptReference {
  status: 'accepted'
  messageId: string
  roomSeq: string
  sentAt: string
}

export type MessageReceipt =
  | { submissionId: string; status: 'unconfirmed' }
  | { submissionId: string; status: 'accepted'; messageId: string; roomSeq: string; sentAt: string }
  | { submissionId: string; status: 'rejected'; code: 'MESSAGE_ID_CONFLICT' | 'MESSAGE_SUBMISSION_EXPIRED' }

export interface MessageSubmission { clientMessageId: string; content: string }

export type HistoryCursor =
  | { beforeSeq: string; limit?: number }
  | { afterSeq: string; throughSeq?: string; limit?: number }
  | { limit?: number }

export interface HistoryPage {
  items: RoomMessage[]
  latestStoredSeq: string
  throughSeq: string
  nextBeforeSeq: string | null
  nextAfterSeq: string | null
}

/**
 * @param roomId 对外房间 UUID
 * @returns 同源房间 API 前缀
 */
function roomUrl(roomId: string) {
  return `/api/v1/rooms/${encodeURIComponent(roomId)}`
}

/**
 * @param sessionId 页面当前的会话标识
 * @param roomId 已加载房间的 UUID
 * @returns 一次性连接票据和有效期
 * @throws ApiRequestError 会话、房间、存储或响应无效
 */
export async function requestRoomTicket(sessionId: string, roomId: string): Promise<TicketResponse> {
  const result = await requestJson<TicketResponse>(`${roomUrl(roomId)}/ws-ticket`, { method: 'POST', sessionId })
  if (typeof result.ticket !== 'string' || !/^[A-Za-z0-9_-]{43}$/.test(result.ticket)
    || !Number.isInteger(result.expiresIn) || result.expiresIn <= 0) {
    throw new ApiRequestError(0, 'RESPONSE_INVALID', '连接票据响应无效。')
  }
  return result
}

/**
 * @param sessionId 页面当前的会话标识
 * @param roomId 已加载房间的 UUID
 * @param body 单次发送的输入快照及客户端标识
 * @returns Broker 确认的预约及可查询的截止时间
 * @throws ApiRequestError 提交遭拒或发送结果无法确认
 */
export async function sendRoomMessage(sessionId: string, roomId: string, body: MessageSubmission): Promise<QueuedSubmission> {
  const result = await requestJson<QueuedSubmission>(`${roomUrl(roomId)}/messages`, { method: 'POST', sessionId, body })
  if (result.status !== 'accepted' || !isUuid(result.submissionId) || !isUuid(result.messageId)
    || !isSequence(result.roomSeq) || result.roomSeq === '0' || !isTimestamp(result.sentAt)
    || !isTimestamp(result.receiptExpiresAt)) {
    throw new ApiRequestError(0, 'RESPONSE_INVALID', '发送结果无法确认。')
  }
  return result
}

/**
 * @param failure 发送响应携带的错误信息
 * @returns 结果未知且查询信息有效时返回回执引用，否则返回 undefined
 */
export function unknownSubmissionReceipt(failure: unknown): SubmissionReceiptReference | undefined {
  if (!(failure instanceof ApiRequestError) || failure.status !== 503 || failure.code !== 'MESSAGE_SUBMISSION_UNKNOWN') return
  const details = failure.details
  if (typeof details === 'object' && details !== null && 'submissionId' in details && 'receiptExpiresAt' in details
    && isUuid(details.submissionId) && isTimestamp(details.receiptExpiresAt)) {
    return { submissionId: details.submissionId, receiptExpiresAt: details.receiptExpiresAt }
  }
}

/**
 * @param sessionId 页面当前的会话标识
 * @param roomId 房间 UUID
 * @param id 从提交响应取得的预约标识
 * @returns 该会话可见的预约结果
 * @throws ApiRequestError 查询失败或回执无效
 */
export async function requestMessageReceipt(sessionId: string, roomId: string, id: string): Promise<MessageReceipt> {
  const result = await requestJson<MessageReceipt>(
    `${roomUrl(roomId)}/messages/submissions/${encodeURIComponent(id)}`, { sessionId })
  if (result.submissionId === id && (result.status === 'unconfirmed'
    || (result.status === 'accepted' && isUuid(result.messageId) && isSequence(result.roomSeq) && result.roomSeq !== '0'
      && isTimestamp(result.sentAt))
    || (result.status === 'rejected' && ['MESSAGE_ID_CONFLICT', 'MESSAGE_SUBMISSION_EXPIRED'].includes(result.code)))) {
    return result
  }
  throw new ApiRequestError(0, 'RESPONSE_INVALID', '回执响应无效。')
}

/**
 * 读取一页历史，允许空页和序号缺口。省略游标时读取最近一页。
 * @param sessionId 页面当前的会话标识
 * @param roomId 当前房间 UUID
 * @param cursor 可选的向上排他游标或向后补拉范围
 * @returns 同一快照中的消息、最大落库序号和对应方向的下一页游标
 * @throws ApiRequestError 历史无法读取或响应无效
 */
export async function requestRoomHistory(sessionId: string, roomId: string, cursor?: HistoryCursor): Promise<HistoryPage> {
  const params = new URLSearchParams()
  const before = cursor && 'beforeSeq' in cursor ? cursor.beforeSeq : undefined
  const range = cursor && 'afterSeq' in cursor ? cursor : undefined
  const pageLimit = cursor?.limit ?? 100
  if (before !== undefined) params.set('beforeSeq', before)
  if (range) {
    params.set('afterSeq', range.afterSeq)
    if (range.throughSeq !== undefined) params.set('throughSeq', range.throughSeq)
  }
  if (cursor?.limit !== undefined) params.set('limit', String(cursor.limit))
  const path = `${roomUrl(roomId)}/messages`
  const query = params.toString()
  const page = await requestJson<HistoryPage>(query ? `${path}?${query}` : path, { sessionId })
  if (!isObject(page) || !Array.isArray(page.items) || page.items.length > pageLimit || !page.items.every(isMessage)
    || !isSequence(page.latestStoredSeq) || !isSequence(page.throughSeq)) {
    throw new ApiRequestError(0, 'RESPONSE_INVALID', '历史响应无效。')
  }
  const latest = BigInt(page.latestStoredSeq)
  const requestedUpper = range?.throughSeq === undefined ? latest : BigInt(range.throughSeq)
  const upper = BigInt(page.throughSeq)
  const first = page.items[0]?.roomSeq
  const last = page.items.at(-1)?.roomSeq
  if (upper !== (requestedUpper < latest ? requestedUpper : latest)
    || (page.nextBeforeSeq !== null && (range || page.items.length !== pageLimit || page.nextBeforeSeq !== first))
    || (page.nextAfterSeq !== null && (!range || page.items.length !== pageLimit || page.nextAfterSeq !== last))) {
    throw new ApiRequestError(0, 'RESPONSE_INVALID', '历史分页游标无效。')
  }

  // 页内序号严格递增。向上边界独立于快照上界，应排除客户端已有的边界消息。
  const exclusiveUpper = before === undefined ? undefined : BigInt(before)
  let previous = range ? BigInt(range.afterSeq) : 0n
  const ids = new Set<string>()
  for (const item of page.items) {
    const sequence = BigInt(item.roomSeq)
    if (sequence <= previous || sequence > upper || (exclusiveUpper !== undefined && sequence >= exclusiveUpper)
      || ids.has(item.messageId)) {
      throw new ApiRequestError(0, 'RESPONSE_INVALID', '历史顺序无法确认。')
    }
    previous = sequence
    ids.add(item.messageId)
  }
  return page
}

/** @returns 同源且尚未发出票据首帧的浏览器连接 */
export function openRoomSocket(): WebSocket {
  const url = new URL('/ws/rooms', window.location.origin)
  url.protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:'
  return new WebSocket(url)
}

/**
 * @param data 浏览器收到的载荷
 * @returns 合法的协议帧，非法时为空
 */
export function decodeRoomFrame(data: unknown): RoomFrame | undefined {
  if (typeof data !== 'string') return undefined
  let frame: unknown
  try {
    frame = JSON.parse(data)
  } catch {
    return undefined
  }
  if (!isObject(frame)) return undefined
  if ((frame.type === 'ready' || frame.type === 'resync_required') && isUuid(frame.roomId)) {
    return { type: frame.type, roomId: frame.roomId }
  }
  if (frame.type === 'error' && typeof frame.code === 'string' && typeof frame.message === 'string') {
    return { type: 'error', code: frame.code, message: frame.message }
  }
  if (frame.type === 'message' && isMessage(frame)) return { ...frame, type: 'message' }
  if (frame.type === 'messages' && Array.isArray(frame.items) && frame.items.length > 0
    && frame.items.every(isMessage)) {
    return { type: 'messages', items: frame.items }
  }
  return undefined
}

function isObject(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === 'object' && !Array.isArray(value)
}

function isMessage(value: unknown): value is RoomMessage {
  return isObject(value) && isSequence(value.roomSeq) && value.roomSeq !== '0' && isUuid(value.messageId)
    && typeof value.senderName === 'string' && value.senderName.length > 0
    && typeof value.content === 'string' && isTimestamp(value.sentAt)
}

/**
 * @param value 原始序号
 * @returns 格式正确且可精确比较
 */
function isSequence(value: unknown): value is string {
  return typeof value === 'string' && /^(0|[1-9]\d{0,18})$/.test(value) && BigInt(value) <= 9223372036854775806n
}

function isUuid(value: unknown): value is string {
  return typeof value === 'string' && /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(value)
}

function isTimestamp(value: unknown): value is string {
  return typeof value === 'string' && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/.test(value)
    && Number.isFinite(Date.parse(value))
}
