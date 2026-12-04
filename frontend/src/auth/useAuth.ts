import { computed, onMounted, onUnmounted, ref } from 'vue'
import { ApiRequestError, bindSessionCsrf, renewSessionCsrf, sessionCsrf } from '../api/requestJson'
import { authClient, type SessionSummary, withSessionLock } from './authClient'

const sessionMarker = 'liveflow:auth:session'

export type WithSession = <T>(call: (sessionId: string) => Promise<T>) => Promise<T>

function sessionChanged() {
  return new ApiRequestError(409, 'AUTH_SESSION_CHANGED', '登录会话已变化，请核对当前登录账号。')
}

export function useAuth() {
  const user = ref<SessionSummary>()
  const restoring = ref(true)
  const busy = ref(false)
  const error = ref('')
  const restoreFailed = ref(false)
  const loggedIn = computed(() => Boolean(user.value))
  const sessionId = computed(() => user.value?.sessionId)
  let generation = 0
  let pendingRestore: Promise<void> | undefined

  function setSession(next?: SessionSummary) {
    generation++
    bindSessionCsrf(next?.sessionId)
    user.value = next
    if (next) void sessionCsrf(next.sessionId).catch(() => undefined)
  }

  function handleMarkerChange(event: StorageEvent) {
    if (event.key !== sessionMarker || sessionId.value === (localStorage.getItem(sessionMarker) ?? undefined)) return
    setSession()
    void restore()
  }

  async function recoverCsrf(target: string) {
    if (sessionId.value === target && localStorage.getItem(sessionMarker) === target) {
      await renewSessionCsrf(target).catch(() => undefined)
    }
  }

  const withSession: WithSession = async call => {
    const target = sessionId.value
    if (!target) throw new ApiRequestError(401, 'AUTH_REQUIRED', '请先登录。')
    const version = generation
    try {
      if (localStorage.getItem(sessionMarker) !== target) throw sessionChanged()
      const result = await call(target)
      // 即使请求成功，旧会话的迟到数据也不能覆盖现在的界面。
      if (version !== generation || localStorage.getItem(sessionMarker) !== target) throw sessionChanged()
      return result
    } catch (cause) {
      if (version === generation && cause instanceof ApiRequestError) {
        if (cause.code === 'AUTH_SESSION_CHANGED') {
          setSession()
          await restore()
        } else if (cause.status === 401) {
          setSession()
          error.value = cause.message
        } else if (cause.code === 'AUTH_CSRF_INVALID') {
          await recoverCsrf(target)
        }
      }
      throw cause
    }
  }

  function restore(): Promise<void> {
    if (pendingRestore) return pendingRestore
    restoring.value = true
    restoreFailed.value = false
    error.value = ''

    const readSession = async () => {
      const version = generation
      const next = await authClient.me()
      if (version !== generation) return
      localStorage.setItem(sessionMarker, next.sessionId)
      setSession(next)
    }
    const action = navigator.locks ? withSessionLock(readSession) : readSession()
    pendingRestore = action.catch(cause => {
      if (cause instanceof ApiRequestError && cause.status === 401) {
        setSession()
        if (cause.code === 'AUTH_REQUIRED') return
      }
      error.value = messageFor(cause)
      restoreFailed.value = cause instanceof ApiRequestError && (cause.status === 0 || cause.status === 503)
    }).finally(() => {
      pendingRestore = undefined
      restoring.value = false
    })
    return pendingRestore
  }

  async function login(username: string, password: string, captchaId: string, captchaAnswer: string): Promise<string | undefined> {
    busy.value = true
    error.value = ''
    restoreFailed.value = false
    try {
      await withSessionLock(async () => {
        const next = await authClient.login(username, password, captchaId, captchaAnswer)
        localStorage.setItem(sessionMarker, next.sessionId)
        setSession(next)
      })
      return undefined
    } catch (cause) {
      if (cause instanceof ApiRequestError && cause.code === 'AUTH_RATE_LIMITED'
        && cause.retryAfterSeconds !== undefined && cause.retryAfterSeconds > 0) {
        error.value = `登录请求过多，请在 ${cause.retryAfterSeconds} 秒后重试。`
      } else {
        error.value = messageFor(cause)
        restoreFailed.value = cause instanceof ApiRequestError && (cause.status === 0 || cause.status === 503)
      }
      return cause instanceof ApiRequestError ? cause.code : 'UNKNOWN'
    } finally {
      busy.value = false
    }
  }

  async function logout() {
    const target = sessionId.value
    if (!target) return
    busy.value = true
    error.value = ''
    try {
      await withSessionLock(async () => {
        if (sessionId.value !== target || localStorage.getItem(sessionMarker) !== target) throw sessionChanged()
        await authClient.logout(target)
        localStorage.removeItem(sessionMarker)
        setSession()
      })
    } catch (cause) {
      if (cause instanceof ApiRequestError && cause.code === 'AUTH_SESSION_CHANGED') {
        await restore()
      } else if (cause instanceof ApiRequestError && cause.status === 401 && sessionId.value === target) {
        setSession()
      } else if (cause instanceof ApiRequestError && cause.code === 'AUTH_CSRF_INVALID') {
        await recoverCsrf(target)
      } else if (cause instanceof ApiRequestError && (cause.status === 0 || cause.status === 503)) {
        await restore()
      }
      error.value = messageFor(cause)
    } finally {
      busy.value = false
    }
  }

  onMounted(() => {
    window.addEventListener('storage', handleMarkerChange)
    void restore()
  })
  onUnmounted(() => window.removeEventListener('storage', handleMarkerChange))

  return { user, loggedIn, restoring, busy, error, restoreFailed, sessionId, restore, login, logout, withSession }
}

function messageFor(cause: unknown): string {
  return cause instanceof ApiRequestError ? cause.message : '认证操作暂不可用，请稍后再试。'
}
