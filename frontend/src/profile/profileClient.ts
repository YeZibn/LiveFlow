import { requestJson } from '../api/requestJson'

const profilePath = '/api/v1/users/me/profile'

export const avatarOptions = [
  { key: 'default', label: '默认' },
  { key: 'blue', label: '蓝色' },
  { key: 'green', label: '绿色' },
  { key: 'orange', label: '橙色' },
] as const

type AvatarKey = typeof avatarOptions[number]['key']

export interface ProfileForm {
  nickname: string
  avatarKey: AvatarKey
  bio: string
}

export interface UserProfile extends ProfileForm {
  userId: string
  username: string
  displayName: string
}

/**
 * 读取当前会话对应账号的个人资料。
 * @param sessionId 页面当前的会话标识
 * @returns 已保存的个人资料，首次读取时返回默认值
 * @throws ApiRequestError 认证、存储或传输失败
 */
export function readProfile(sessionId: string) {
  return requestJson<UserProfile>(profilePath, { sessionId })
}

/**
 * 提交完整表单，由请求层附带页面会话标识和 CSRF 请求头。
 * @param sessionId 页面当前的会话标识
 * @param form 此次提交的资料快照
 * @returns 服务端保存并规范化后的完整资料
 * @throws ApiRequestError 认证、校验、存储或传输失败
 */
export function saveProfile(sessionId: string, form: ProfileForm) {
  return requestJson<UserProfile>(profilePath, { method: 'PUT', sessionId, body: form })
}
