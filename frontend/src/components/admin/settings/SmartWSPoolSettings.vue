<template>
  <section class="card" aria-labelledby="smartws-capacity-title" data-testid="smartws-capacity">
    <div class="grid grid-cols-[1fr_auto] items-center gap-x-2 gap-y-1 border-b border-gray-100 px-4 py-3 sm:px-6 sm:py-4 dark:border-dark-700">
      <h2 id="smartws-capacity-title" class="text-lg font-semibold text-gray-900 dark:text-white">
        {{ t('admin.settings.smartWSPool.title') }}
      </h2>
      <button type="button" class="btn btn-secondary btn-sm sm:row-span-2 sm:self-start" :disabled="busy"
        :aria-label="refreshLabel" :title="refreshLabel" data-testid="smartws-refresh" @click="load">
        <Icon name="refresh" size="sm" :class="{ 'animate-spin': loading }" />
        <span class="hidden sm:inline">{{ refreshLabel }}</span>
      </button>
      <p class="col-span-2 text-sm text-gray-500 sm:col-span-1 dark:text-gray-400">{{ t('admin.settings.smartWSPool.description') }}</p>
    </div>
    <div class="space-y-4 p-4 sm:space-y-5 sm:p-6">
      <p v-if="loading && !current" role="status" class="text-sm text-gray-500">{{ t('common.loading') }}</p>
      <template v-if="current">
        <dl class="grid grid-cols-2 gap-3 rounded-lg bg-gray-50 p-3 sm:grid-cols-4 sm:gap-4 sm:p-4 dark:bg-dark-800">
          <div v-for="metric in metrics" :key="metric.label" class="min-w-0 break-words">
            <dt class="text-xs text-gray-500 dark:text-gray-400">{{ metric.label }}</dt>
            <dd class="mt-1 font-semibold tabular-nums text-gray-900 dark:text-white">{{ metric.value }}</dd>
          </div>
        </dl>
        <div class="grid gap-4 sm:grid-cols-2 sm:gap-5">
          <div>
            <label for="smartws-account-limit" class="label">{{ t('admin.settings.smartWSPool.account') }}</label>
            <input id="smartws-account-limit" v-model="account" type="number" inputmode="numeric" min="1" step="1" required
              class="input" :disabled="busy" :aria-invalid="!validAccount" aria-describedby="smartws-account-hint"
              @input="clearNotice" @keydown.enter.prevent="save" />
            <p id="smartws-account-hint" class="mt-1 text-xs text-gray-500 dark:text-gray-400">
              {{ t('admin.settings.smartWSPool.effective', { value: fmt(current.runtime.account_capacity) }) }}
            </p>
          </div>
          <div>
            <label for="smartws-process-limit" class="label">{{ t('admin.settings.smartWSPool.total') }}</label>
            <input id="smartws-process-limit" v-model="total" type="number" inputmode="numeric" :min="validAccount ? Number(account) : 1"
              step="1" required class="input" :disabled="busy" :aria-invalid="!validTotal || !!invalid"
              aria-describedby="smartws-process-hint" @input="clearNotice" @keydown.enter.prevent="save" />
            <p id="smartws-process-hint" class="mt-1 text-xs text-gray-500 dark:text-gray-400">
              {{ t('admin.settings.smartWSPool.effective', { value: fmt(current.runtime.capacity_limit) }) }}
            </p>
          </div>
        </div>
        <p v-if="invalid" class="text-sm text-red-600 dark:text-red-400" role="alert">{{ invalid }}</p>
        <p v-else-if="dirty" class="text-sm font-medium text-primary-700 dark:text-primary-300" data-testid="smartws-preview">
          {{ t('admin.settings.smartWSPool.preview', { count: current.runtime.account_count, capacity: fmt(preview) }) }}
        </p>
        <p class="text-sm text-gray-500 dark:text-gray-400">{{ t('admin.settings.smartWSPool.hint') }}</p>
        <p v-if="!invalid && shrinking" class="text-sm text-amber-700 dark:text-amber-400">
          {{ t('admin.settings.smartWSPool.shrink') }}
        </p>
      </template>
      <p v-if="error" role="alert" class="text-sm text-red-600 dark:text-red-400">{{ error }}</p>
      <p v-if="notice" role="status" class="text-sm text-emerald-700 dark:text-emerald-400">{{ notice }}</p>
      <div v-if="current" class="flex flex-wrap justify-end gap-2 border-t border-gray-100 pt-4 sm:gap-3 dark:border-dark-700">
        <button type="button" class="btn btn-secondary" :disabled="busy || conflict" data-testid="smartws-defaults" @click="reset">
          {{ t('admin.settings.smartWSPool.defaults') }}
        </button>
        <button type="button" class="btn btn-primary scroll-mb-24" :disabled="!canSave" data-testid="smartws-save" @click="save">
          <Icon name="check" size="sm" />
          {{ saving ? t('common.saving') : t('admin.settings.smartWSPool.save') }}
        </button>
      </div>
    </div>
  </section>
</template>

<script setup lang="ts">
import { computed, onActivated, onMounted, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import Icon from '@/components/icons/Icon.vue'
import { adminAPI } from '@/api'
import type { SmartWSPoolSettings } from '@/api/admin/settings'
import { extractApiErrorCode } from '@/utils/apiError'

const { t, locale } = useI18n()
const current = ref<SmartWSPoolSettings | null>(null)
const account = ref<number | string>('')
const total = ref<number | string>('')
const loading = ref(false)
const saving = ref(false)
const error = ref('')
const notice = ref('')
const conflict = ref(false)
const busy = computed(() => loading.value || saving.value)
const validAccount = computed(() => Number.isSafeInteger(Number(account.value)) && Number(account.value) > 0)
const validTotal = computed(() => Number.isSafeInteger(Number(total.value)) && Number(total.value) > 0)
const invalid = computed(() => {
  if (!validAccount.value || !validTotal.value) return t('admin.settings.smartWSPool.invalid')
  if (Number(total.value) < Number(account.value)) return t('admin.settings.smartWSPool.tooSmall')
  return ''
})
const dirty = computed(() => !!current.value && (
  Number(account.value) !== current.value.limits.max_conns_per_account ||
  Number(total.value) !== current.value.limits.max_conns_total
))
const canSave = computed(() => dirty.value && !invalid.value && !conflict.value && !busy.value)
const refreshLabel = computed(() => dirty.value ? t('admin.settings.smartWSPool.discard') : t('common.refresh'))
const shrinking = computed(() => !!current.value && (
  Number(account.value) < current.value.limits.max_conns_per_account ||
  Number(total.value) < current.value.limits.max_conns_total
))
const preview = computed(() => Math.min(Number(total.value),
  Math.max(128, (current.value?.runtime.account_count ?? 0) * Number(account.value))))
function fmt(value: number) {
  return value.toLocaleString(locale.value)
}
const metrics = computed(() => {
  const r = current.value?.runtime
  if (!r) return []
  return [
    { label: t('admin.settings.smartWSPool.accounts'), value: fmt(r.account_count) },
    { label: t('admin.settings.smartWSPool.connections'), value: fmt(r.connections) + ' / ' + fmt(r.capacity) },
    { label: t('admin.settings.smartWSPool.active'), value: fmt(r.active) + ' / ' + fmt(r.idle) },
    { label: t('admin.settings.smartWSPool.prewarm'), value: fmt(r.prewarm_target) },
  ]
})
function clearNotice() {
  notice.value = ''
  if (!conflict.value) error.value = ''
}
function apply(data: SmartWSPoolSettings) {
  current.value = data
  account.value = data.limits.max_conns_per_account
  total.value = data.limits.max_conns_total
  conflict.value = false
  error.value = ''
}
async function load() {
  if (busy.value) return
  loading.value = true
  notice.value = ''
  try {
    apply(await adminAPI.settings.getSmartWSPoolSettings())
  } catch {
    error.value = t('admin.settings.smartWSPool.loadFailed')
  } finally {
    loading.value = false
  }
}
function reset() {
  if (!current.value || busy.value || conflict.value) return
  clearNotice()
  account.value = current.value.defaults.max_conns_per_account
  total.value = current.value.defaults.max_conns_total
}
async function save() {
  if (!canSave.value || !current.value) return
  saving.value = true
  clearNotice()
  try {
    const updated = await adminAPI.settings.updateSmartWSPoolSettings({
      max_conns_per_account: Number(account.value),
      max_conns_total: Number(total.value),
      revision: current.value.limits.revision,
    })
    apply(updated)
    notice.value = t('admin.settings.smartWSPool.saved')
  } catch (cause) {
    const e = cause as { status?: number; response?: { status?: number } }
    conflict.value = (e?.status ?? e?.response?.status) === 409 || extractApiErrorCode(cause) === 'SMARTWS_CAPACITY_CONFLICT'
    error.value = conflict.value ? t('admin.settings.smartWSPool.conflict') : t('admin.settings.smartWSPool.saveFailed')
  } finally {
    saving.value = false
  }
}
onMounted(load)
onActivated(() => {
  if (current.value && !dirty.value) void load()
})
</script>
