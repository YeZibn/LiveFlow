<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref } from 'vue'
import { ApiRequestError } from '../api/requestJson'
import { authClient, type CaptchaPurpose } from './authClient'

const props = defineProps<{
  purpose: CaptchaPurpose
  inputId: string
  disabled?: boolean
}>()

const captchaId = defineModel<string>('captchaId', { default: '' })
const answer = defineModel<string>('answer', { default: '' })

const image = ref('')
const loading = ref(false)
const loadError = ref('')
let active = true
let pending: Promise<void> | undefined

/**
 * 拉取一道新的算术验证码并清空当前输入。在途请求去重，避免单次动作并发消耗配额。
 */
function refresh(): Promise<void> {
  if (pending) return pending
  loading.value = true
  loadError.value = ''
  answer.value = ''
  captchaId.value = ''

  pending = authClient.fetchCaptcha(props.purpose).then(challenge => {
    if (!active) return
    captchaId.value = challenge.captchaId
    image.value = challenge.image
  }).catch(cause => {
    if (!active) return
    image.value = ''
    if (cause instanceof ApiRequestError && cause.code === 'AUTH_RATE_LIMITED'
      && cause.retryAfterSeconds !== undefined && cause.retryAfterSeconds > 0) {
      loadError.value = `获取验证码过于频繁，请在 ${cause.retryAfterSeconds} 秒后重试。`
    } else {
      loadError.value = cause instanceof ApiRequestError ? cause.message : '验证码暂不可用，请稍后重试。'
    }
  }).finally(() => {
    pending = undefined
    loading.value = false
  })
  return pending
}

onMounted(() => {
  void refresh()
})

onBeforeUnmount(() => {
  active = false
})

defineExpose({ refresh })
</script>

<template>
  <div class="ui-field">
    <label :for="inputId">计算验证</label>
    <div class="captcha-row">
      <input
        :id="inputId"
        v-model.trim="answer"
        class="ui-input captcha-input"
        type="text"
        inputmode="numeric"
        autocomplete="off"
        spellcheck="false"
        maxlength="3"
        pattern="0|[1-9][0-9]{0,2}"
        placeholder="请输入计算结果"
        :disabled="disabled || loading"
        required
      />
      <button
        class="captcha-image-button"
        type="button"
        :disabled="disabled || loading"
        :aria-label="loading ? '正在刷新验证码' : '点击刷新计算验证码'"
        title="点击刷新验证码"
        @click="refresh"
      >
        <img v-if="image" :src="image" alt="算术验证码" width="160" height="48" />
        <span v-else class="captcha-placeholder">{{ loading ? '加载中…' : '点击重试' }}</span>
      </button>
    </div>
    <small v-if="loadError" class="captcha-error" role="alert">{{ loadError }}</small>
    <small v-else>看不清可点击图片刷新，有效期 2 分钟。</small>
  </div>
</template>

<style scoped>
.captcha-row {
  display: grid;
  grid-template-columns: minmax(0, 1fr) 10rem;
  gap: 0.65rem;
  align-items: stretch;
}

.captcha-input {
  min-width: 0;
}

.captcha-image-button {
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 0;
  border: 1px solid var(--border, #d4d8dd);
  border-radius: 0.6rem;
  background: #f8fafc;
  cursor: pointer;
  overflow: hidden;
  min-height: 3rem;
}

.captcha-image-button:disabled {
  cursor: not-allowed;
  opacity: 0.65;
}

.captcha-image-button img {
  display: block;
  width: 100%;
  height: 100%;
  object-fit: contain;
}

.captcha-placeholder {
  font-size: 0.85rem;
  color: var(--muted);
}

.captcha-error {
  color: #b42318;
}
</style>
