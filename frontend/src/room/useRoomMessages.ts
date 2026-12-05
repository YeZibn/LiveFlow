import { computed, onBeforeUnmount, onMounted, ref, shallowReactive, shallowRef, watch } from 'vue'
import { ApiRequestError } from '../api/requestJson'
import type { WithSession } from '../auth/useAuth'
import { decodeRoomFrame, openRoomSocket, requestMessageReceipt, requestRoomHistory, requestRoomTicket, sendRoomMessage,
  MAX_ROOM_SEQUENCE, unknownSubmissionReceipt, type MessageSubmission, type RoomMessage, type SubmissionReceiptReference } from './roomMessagesClient'

const RECONNECT_DELAYS = [500, 1200, 3000]
const RECENT_WINDOW_LIMIT = 50

interface ReadingHistory {
  messages: RoomMessage[]
  /** 回看开始时最晚的一条。更晚的消息只进入最近窗口。 */
  head: bigint
  before?: string
  status: 'idle' | 'loading' | 'error' | 'end'
  loaded: boolean
}

interface PendingSubmission {
  body: MessageSubmission
  draftRevision: number
  receipt?: SubmissionReceiptReference
  unknown?: boolean
}

/**
 * @param roomId 已加载房间的 UUID
 * @param withSession 当前会话的受保护请求入口
 * @returns 面板连接、历史、草稿与发送回执状态
 */
export function useRoomMessages(roomId: string, withSession: WithSession) {
  const state = ref<'connecting' | 'ready' | 'reconnecting' | 'offline'>('connecting')
  const connectionError = ref('')
  const recent = shallowRef<RoomMessage[]>([])
  const reading = shallowRef<ReadingHistory>()
  const messages = computed(() => reading.value?.messages ?? recent.value)
  const isReading = computed(() => reading.value !== undefined)
  const olderStatus = computed(() => reading.value?.status ?? 'idle')
  const hasNewMessages = computed(() => {
    const latest = recent.value.at(-1)
    return !!reading.value && !!latest && BigInt(latest.roomSeq) > reading.value.head
  })
  const canFollowFromBottom = computed(() => !!reading.value && !reading.value.loaded && reading.value.status !== 'loading' && !hasNewMessages.value)
  const content = ref('')
  const submitting = ref(false)
  const feedback = ref('')
  const cooldownSeconds = ref(0)
  const failed = ref(false)
  const showSubmissionActions = ref(false)
  const pending = ref<PendingSubmission>()
  const pendingContent = computed(() => pending.value?.unknown ? pending.value.body.content : '')
  const canCheckReceipt = computed(() => pending.value?.receipt !== undefined)
  const checkingReceipt = ref(false)
  let receiptExpiry: number | undefined
  let cooldownTimer: number | undefined
  let socket: WebSocket | undefined
  let reconnectTimer: number | undefined
  let readyTimer: number | undefined
  let retries = 0
  let generation = 0
  let active = true
  let draftRevision = 0
  watch(content, () => { draftRevision++ }, { flush: 'sync' })

  const canSend = computed(() => state.value === 'ready' && !submitting.value
    && cooldownSeconds.value === 0 && pending.value === undefined && content.value.trim().length > 0)

  onMounted(() => void connect())
  onBeforeUnmount(() => {
    // 父组件以房间和会话为 key。所有未完成的旧回调在卸载后失效。
    active = false
    generation++
    window.clearTimeout(readyTimer)
    window.clearTimeout(reconnectTimer)
    endReading()
    window.clearTimeout(cooldownTimer)
    clearPending()
    socket?.close()
  })

  /**
   * @param attempt 发起回调的连接代次
   * @param connection 可选的具体连接
   * @returns 活动页面和当前连接仍匹配时为 true
   */
  function current(attempt: number, connection?: WebSocket) {
    return active && attempt === generation && (!connection || socket === connection)
  }

  /** @param attempt 失败的连接代次 */
  function scheduleReconnect(attempt: number) {
    if (!current(attempt)) return
    const delay = RECONNECT_DELAYS[retries]
    if (delay === undefined) {
      state.value = 'offline'
      return
    }
    retries++
    state.value = 'reconnecting'
    reconnectTimer = window.setTimeout(() => {
      if (current(attempt)) void connect()
    }, delay + Math.floor(Math.random() * delay / 4))
  }

  /** @returns 申请票据，注册当前连接的生命周期及消息回调 */
  async function connect() {
    const attempt = ++generation
    window.clearTimeout(readyTimer)
    window.clearTimeout(reconnectTimer)
    socket?.close()
    socket = undefined
    connectionError.value = ''
    state.value = retries === 0 ? 'connecting' : 'reconnecting'
    try {
      const issued = await withSession(sessionId => requestRoomTicket(sessionId, roomId))
      if (!current(attempt)) return
      const connection = openRoomSocket()
      socket = connection
      readyTimer = window.setTimeout(() => {
        if (current(attempt, connection)) connection.close()
      }, 8000)
      connection.onopen = () => {
        if (!current(attempt, connection)) return
        try {
          connection.send(JSON.stringify({ type: 'auth', ticket: issued.ticket }))
        } catch {
          connectionError.value = '连接未能提交票据，请重试。'
          connection.close()
        }
      }
      connection.onmessage = event => {
        if (!current(attempt, connection)) return
        const frame = decodeRoomFrame(event.data)
        if (!frame || ('roomId' in frame && frame.roomId !== roomId)) {
          connectionError.value = '连接响应无效，请重试。'
          connection.close()
          return
        }
        if (frame.type === 'ready') {
          window.clearTimeout(readyTimer)
          retries = 0
          state.value = 'ready'
        } else if (frame.type === 'error') {
          connectionError.value = frame.message
          connection.close()
        } else if (state.value === 'ready') {
          if (frame.type === 'message') {
            receiveLiveMessages([frame])
          } else if (frame.type === 'messages') {
            receiveLiveMessages(frame.items)
          }
        }
      }
      connection.onclose = () => {
        if (!current(attempt, connection)) return
        socket = undefined
        window.clearTimeout(readyTimer)
        scheduleReconnect(attempt)
      }
    } catch (cause) {
      if (!current(attempt)) return
      if (cause instanceof ApiRequestError) {
        connectionError.value = cause.message
        if (!current(attempt)) return
        if ([400, 401, 404].includes(cause.status)) {
          state.value = 'offline'
          return
        }
      } else {
        connectionError.value = '无法建立弹幕连接，请重试。'
      }
      scheduleReconnect(attempt)
    }
  }

  /** 清除自动重试次数并申请新票据，保留当前房间及会话的消息列表。 */
  function reconnect() {
    retries = 0
    void connect()
  }

  function receiveLiveMessages(incoming: RoomMessage[]) {
    const current = recent.value
    const merged = mergeMessages(current, incoming)
    const window = merged.length > RECENT_WINDOW_LIMIT ? merged.slice(-RECENT_WINDOW_LIMIT) : merged
    if (window.length !== current.length || window.some((item, index) => item !== current[index])) recent.value = window
  }

  /** 离开底部时冻结可见列表，直到观众主动打开持久历史。 */
  function beginReading() {
    if (reading.value) return
    const displayed = recent.value
    const latest = displayed.at(-1)
    const head = latest ? BigInt(latest.roomSeq) : 0n
    reading.value = shallowReactive<ReadingHistory>({
      messages: displayed,
      head,
      status: 'idle',
      loaded: false,
    })
  }

  /** 释放当前回看和它的请求身份，使迟到结果失效。 */
  function endReading() {
    reading.value = undefined
  }

  /**
   * 读取并合并更早一页。失败时保留游标，供用户重试。
   * @returns 本次加载结束或无可用游标时完成
   */
  async function loadOlder() {
    beginReading()
    const view = reading.value
    if (!view || view.status === 'end' || view.status === 'loading') return
    const firstPage = !view.loaded
    if (firstPage && view.status === 'idle') {
      const latest = recent.value.at(-1)
      const head = latest ? BigInt(latest.roomSeq) : 0n
      if (head > 0n && head < MAX_ROOM_SEQUENCE) view.before = String(head + 1n)
    }
    const beforeSeq = view.before
    view.status = 'loading'
    try {
      const page = await withSession(sessionId => requestRoomHistory(sessionId, roomId, { beforeSeq }))
      // 连接重建不影响历史 GET，只有退出回看或更换房间会作废本次结果。
      if (view !== reading.value) return
      view.messages = firstPage ? page.items : mergeMessages(view.messages, page.items)
      view.before = page.nextBeforeSeq ?? undefined
      view.loaded = true
      view.status = page.nextBeforeSeq === null ? 'end' : 'idle'
    } catch {
      if (view === reading.value) view.status = 'error'
    }
  }

  /** 两种唯一键均去重，保留房间序号顺序。 */
  function mergeMessages(existing: RoomMessage[], incoming: RoomMessage[]) {
    const sequences = new Set(existing.map(message => message.roomSeq))
    const ids = new Set(existing.map(message => message.messageId))
    const merged = [...existing]
    for (const item of incoming) {
      if (sequences.has(item.roomSeq) || ids.has(item.messageId)) continue
      sequences.add(item.roomSeq)
      ids.add(item.messageId)
      merged.push(item)
    }
    return merged.sort((a, b) => BigInt(a.roomSeq) < BigInt(b.roomSeq) ? -1 : 1)
  }

  /** @returns 校验草稿、创建本次标识并至多发出一个发送 POST */
  async function send() {
    if (!canSend.value) return
    const raw = content.value
    const normalized = raw.replace(/^\p{White_Space}+|\p{White_Space}+$/gu, '')
    failed.value = false
    feedback.value = ''
    if (/[\u0000-\u001f\u007f-\u009f\u2028\u2029\uD800-\uDFFF]/u.test(raw)
      || [...normalized].length < 1 || [...normalized].length > 100) {
      failed.value = true
      feedback.value = '请输入 1–100 个字符的单行弹幕。'
      return
    }
    pending.value = { body: { clientMessageId: crypto.randomUUID(), content: raw }, draftRevision }
    const submission = pending.value
    submitting.value = true
    try {
      // 后端已在 Broker 确认后直接返回含 messageId 与 roomSeq 的 202 (status=accepted)，
      // 收到即代表发送成功，无需再开启常规 500ms 回执轮询；实时帧到达时按 messageId/roomSeq 自动去重。
      await withSession(sessionId => sendRoomMessage(sessionId, roomId, submission.body))
      if (!active || pending.value !== submission) return
      clearSubmittedDraft(submission)
      failed.value = false
      feedback.value = '弹幕已发送。'
      clearPending()
    } catch (cause) {
      if (!active || pending.value !== submission) return
      failed.value = true
      if (!(cause instanceof ApiRequestError) || cause.status === 0
        || (cause.status >= 500 && !['ROOM_MESSAGES_UNAVAILABLE', 'AUTH_SERVICE_UNAVAILABLE'].includes(cause.code))) {
        submission.unknown = true
        // 将未知提交留在结果区，避免其文本作为尚未提交的草稿再次发送。
        clearSubmittedDraft(submission)
        const receipt = unknownSubmissionReceipt(cause)
        if (receipt) trackReceipt(submission, receipt)
        showSubmissionActions.value = true
        feedback.value = '发送结果未确认，消息可能已送达。'
      } else {
        const waitSeconds = cause.retryAfterSeconds
        const limited = cause.code === 'MESSAGE_RATE_LIMITED' && waitSeconds !== undefined && waitSeconds > 0
        if (limited) {
          startCooldown(waitSeconds)
          feedback.value = ''
        } else {
          feedback.value = ['ROOM_MESSAGES_UNAVAILABLE', 'AUTH_SERVICE_UNAVAILABLE'].includes(cause.code)
            ? '弹幕暂未发送，服务暂时不可用。' : cause.message
        }
        clearPending()
      }
    } finally {
      if (active) submitting.value = false
    }
  }

  /**
   * @param submission 原操作，换房或放弃跟踪后不会接收迟到结果
   * @param receipt 服务端验证后的只读查询标识和截止时间
   */
  function trackReceipt(submission: PendingSubmission, receipt: SubmissionReceiptReference) {
    submission.receipt = receipt
    receiptExpiry = window.setTimeout(() => expireSubmission(submission),
      Math.max(0, Date.parse(receipt.receiptExpiresAt) - Date.now()))
  }

  /** 手动查询发送结果未知时的服务端回执，更新终态或保持可继续查询。 */
  async function checkReceipt() {
    const submission = pending.value
    if (!submission?.receipt || checkingReceipt.value || !active) return
    const { submissionId, receiptExpiresAt } = submission.receipt
    if (Date.now() >= Date.parse(receiptExpiresAt)) {
      expireSubmission(submission)
      return
    }
    checkingReceipt.value = true
    try {
      const receipt = await withSession(sessionId => requestMessageReceipt(sessionId, roomId, submissionId))
      if (!active || pending.value !== submission) return
      if (receipt.status === 'accepted') {
        clearSubmittedDraft(submission)
        failed.value = false
        feedback.value = '弹幕已发送。'
        clearPending()
        return
      }
    } catch (cause) {
      if (!active || pending.value !== submission) return
      if (cause instanceof ApiRequestError && cause.status === 401) {
        failed.value = true
        feedback.value = cause.message
        clearPending()
        return
      }
    } finally {
      if (active && pending.value === submission) checkingReceipt.value = false
    }
    feedback.value = '发送结果未确认，消息可能已送达。'
    showSubmissionActions.value = true
  }

  /**
   * 以单调时钟计算本地剩余时间，后台标签页定时器延迟时直接追上实际截止。
   * @param seconds 服务端 Retry-After 给出的整数秒
   */
  function startCooldown(seconds: number) {
    const deadline = performance.now() + seconds * 1000
    window.clearTimeout(cooldownTimer)
    function update() {
      const remainingMillis = deadline - performance.now()
      cooldownSeconds.value = Math.max(0, Math.ceil(remainingMillis / 1000))
      if (cooldownSeconds.value > 0) {
        const nextTick = remainingMillis - (cooldownSeconds.value - 1) * 1000
        cooldownTimer = window.setTimeout(update, nextTick)
      }
    }
    update()
  }

  /** @param submission 达到回执查询截止的操作 */
  function expireSubmission(submission: PendingSubmission) {
    if (!active || pending.value !== submission) return
    failed.value = true
    feedback.value = '回执查询期限已结束，发送结果仍未确认。'
    clearSubmittedDraft(submission)
    clearPending()
  }

  /** 停止追踪当前提交，保留草稿供用户明确提交新内容。 */
  function clearPending() {
    pending.value = undefined
    showSubmissionActions.value = false
    checkingReceipt.value = false
    window.clearTimeout(receiptExpiry)
  }

  /** @param submission 使用提交时的草稿代次，避免迟到的回执清除用户新编辑的内容 */
  function clearSubmittedDraft(submission: PendingSubmission) {
    if (draftRevision === submission.draftRevision) content.value = ''
  }

  /** 结束跟踪，保留用户已编辑的新草稿。 */
  function dismissSubmission() {
    if (pending.value) clearSubmittedDraft(pending.value)
    clearPending()
    feedback.value = ''
    failed.value = false
  }

  return { state, connectionError, messages, content, submitting, canSend, feedback, failed, reconnect, send,
    cooldownSeconds, showSubmissionActions, pendingContent, canCheckReceipt,
    checkingReceipt, checkReceipt, dismissSubmission, isReading, olderStatus, hasNewMessages,
    canFollowFromBottom, beginReading, endReading, loadOlder }
}
