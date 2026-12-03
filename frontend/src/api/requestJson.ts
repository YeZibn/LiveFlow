/** 同源 API 的公开失败，status 为 0 表示传输结果无法确认。 */
export class ApiRequestError extends Error {
  /**
   * 构造供界面按状态码、业务错误码和字段提示处理的错误。
   * @param status HTTP 状态，0 表示无可确认的 HTTP 结果
   * @param code 服务端错误码或客户端映射的错误码
   * @param message 可直接展示的简短说明
   * @param fieldErrors 可选的表单字段错误
   * @param retryAfterSeconds 限流时建议等待的整数秒数
   * @param details 由具体接口负责校验的错误附加字段
   */
  constructor(readonly status: number, readonly code: string, message: string,
    readonly fieldErrors?: Record<string, string>, readonly retryAfterSeconds?: number, readonly details?: unknown) {
    super(message)
  }
}

interface SessionCsrf {
  sessionId: string
  token?: string
  pending?: Promise<string>
}

let currentCsrf: SessionCsrf | undefined

/** 保存当前页面的令牌作用域，先前在途的响应无法写入新作用域。 */
export function bindSessionCsrf(sessionId?: string) {
  if (currentCsrf?.sessionId !== sessionId) {
    currentCsrf = sessionId ? { sessionId } : undefined
  }
}

export async function getCsrfToken(scope: 'pre-auth' | 'session', sessionId?: string) {
  const result = await requestJson<{ token?: unknown }>(`/api/v1/auth/csrf?scope=${scope}`, { sessionId })
  if (typeof result.token !== 'string' || !/^[A-Za-z0-9_-]{43}$/.test(result.token)) {
    throw new ApiRequestError(0, 'RESPONSE_INVALID', '服务响应无法确认。')
  }
  return result.token
}

export async function sessionCsrf(sessionId: string): Promise<string> {
  const binding = currentCsrf
  if (binding?.sessionId !== sessionId) {
    throw new ApiRequestError(409, 'AUTH_SESSION_CHANGED', '登录会话已变化，请核对当前登录账号。')
  }
  if (binding.token) return binding.token
  binding.pending ??= getCsrfToken('session', sessionId).then(token => {
    if (currentCsrf !== binding) {
      throw new ApiRequestError(409, 'AUTH_SESSION_CHANGED', '登录会话已变化，请核对当前登录账号。')
    }
    binding.token = token
    return token
  }).finally(() => {
    binding.pending = undefined
  })
  return binding.pending
}

export function renewSessionCsrf(sessionId: string) {
  if (currentCsrf?.sessionId === sessionId && !currentCsrf.pending) {
    currentCsrf.token = undefined
  }
  return sessionCsrf(sessionId)
}

/**
 * 调用同源 JSON 接口。写请求附带 CSRF，受保护的请求由调用方提供页面会话标识。
 * @param path 以 /api/ 开头的接口路径
 * @param options HTTP 方法、正文、可选的页面会话标识及匿名写请求的令牌
 * @returns 成功响应的数据，204 时返回 undefined
 * @throws ApiRequestError HTTP 失败、响应无效或网络错误
 */
export async function requestJson<T>(path: string, options: {
  method?: 'GET' | 'POST' | 'PUT'
  body?: object
  sessionId?: string
  csrfToken?: string
} = {}): Promise<T> {
  const headers = new Headers({ Accept: 'application/json' })
  if (options.body) {
    headers.set('Content-Type', 'application/json')
  }
  if (options.method === 'POST' || options.method === 'PUT') {
    const token = options.csrfToken ?? (options.sessionId ? await sessionCsrf(options.sessionId) : undefined)
    if (token) headers.set('X-CSRF-TOKEN', token)
  }
  if (options.sessionId) {
    headers.set('X-Session-Id', options.sessionId)
  }

  try {
    const response = await fetch(path, {
      method: options.method,
      headers,
      body: options.body && JSON.stringify(options.body),
      credentials: 'same-origin',
      cache: 'no-store',
      signal: AbortSignal.timeout(8000),
    })
    // 退出成功返回空响应。
    if (response.status === 204) {
      return undefined as T
    }
    const body = await response.json().catch(() => undefined)
    if (!response.ok) {
      // HTTP 错误即使没有 JSON 正文，也保留状态码供调用方区分过期、限流和结果不明。
      const retryAfter = response.headers.get('Retry-After')
      const seconds = retryAfter && /^\d+$/.test(retryAfter) ? Number(retryAfter) : undefined
      throw new ApiRequestError(response.status, body?.code ?? 'HTTP_ERROR',
        body?.message ?? '服务暂不可用，请稍后再试。', body?.fieldErrors, seconds, body)
    }
    if (body == null) {
      throw new ApiRequestError(0, 'RESPONSE_INVALID', '服务响应无法确认。')
    }
    return body as T
  } catch (error) {
    if (error instanceof ApiRequestError) {
      throw error
    }
    throw new ApiRequestError(0, 'NETWORK_ERROR', '无法确认请求结果，请检查网络。')
  }
}
