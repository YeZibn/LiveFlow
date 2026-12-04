import { ApiRequestError, getCsrfToken, requestJson } from '../api/requestJson'

const base = '/api/v1/auth'
const lockName = 'liveflow:auth:write'

export type CaptchaPurpose = 'login' | 'register'

export interface CaptchaChallenge {
  captchaId: string
  image: string
  expiresAt: string
}

export interface CurrentUser {
  userId: string
  username: string
}

export interface SessionSummary extends CurrentUser {
  sessionId: string
  sessionExpiresAt: string
}

export async function withSessionLock<T>(action: () => Promise<T>): Promise<T> {
  if (!navigator.locks) {
    throw new ApiRequestError(0, 'AUTH_LOCK_UNAVAILABLE',
      '当前浏览器环境无法安全协调登录，请通过 HTTPS 或本地回环地址打开受支持的浏览器。')
  }
  return navigator.locks.request(lockName, action)
}

async function anonymousWrite<T>(action: string, username: string, password: string,
  captchaId: string, captchaAnswer: string) {
  const csrfToken = await getCsrfToken('pre-auth')
  return requestJson<T>(`${base}/${action}`, {
    method: 'POST',
    csrfToken,
    body: { username, password, captchaId, captchaAnswer },
  })
}

export const authClient = {
  fetchCaptcha: (purpose: CaptchaPurpose) =>
    requestJson<CaptchaChallenge>(`${base}/captcha?purpose=${encodeURIComponent(purpose)}`),
  register: (username: string, password: string, captchaId: string, captchaAnswer: string) =>
    withSessionLock(() => anonymousWrite<CurrentUser>('register', username, password, captchaId, captchaAnswer)),
  // 调用方持有同一把锁，直到处理完新的账号会话。
  login: (username: string, password: string, captchaId: string, captchaAnswer: string) =>
    anonymousWrite<SessionSummary>('login', username, password, captchaId, captchaAnswer),
  logout: (sessionId: string) =>
    requestJson<void>(`${base}/logout`, { method: 'POST', sessionId, body: { sessionId } }),
  me: () => requestJson<SessionSummary>(`${base}/me`),
}
