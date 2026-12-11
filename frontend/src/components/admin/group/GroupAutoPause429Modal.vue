<template>
  <BaseDialog :show="show" :title="t('admin.groups.autoPause429.title')" @close="close">
    <div class="space-y-4">
      <p class="font-medium text-gray-900 dark:text-white">{{ group?.name }}</p>
      <p class="text-sm text-gray-600 dark:text-gray-400">{{ t('admin.groups.autoPause429.description') }}</p>
      <p v-if="loading" role="status">{{ t('common.loading') }}</p>
      <p v-if="error" role="alert" class="text-sm text-red-600">{{ error }}</p>
      <label class="flex items-center gap-3 text-sm">
        <input v-model="enabled" type="checkbox" :disabled="loading || saving || !policy" />
        {{ t('admin.groups.autoPause429.enable') }}
      </label>
      <div class="grid grid-cols-1 gap-4 sm:grid-cols-3">
        <label class="text-sm">{{ t('admin.groups.autoPause429.window') }}
          <input v-model.number="windowSeconds" data-testid="window" type="number" min="10" max="600" step="1" class="input mt-1 w-full" :disabled="loading || saving || !policy" />
        </label>
        <label class="text-sm">{{ t('admin.groups.autoPause429.count') }}
          <input v-model.number="failureThreshold" data-testid="count" type="number" min="1" max="10000" step="1" class="input mt-1 w-full" :disabled="loading || saving || !policy" />
        </label>
        <label class="text-sm">{{ t('admin.groups.autoPause429.quota') }}
          <input v-model.number="quotaThreshold" data-testid="quota" type="number" min="1" max="100" step="1" class="input mt-1 w-full" :disabled="loading || saving || !policy" />
        </label>
      </div>
      <p v-if="policy && !valid" role="alert" class="text-sm text-red-600">{{ t('admin.groups.autoPause429.invalid') }}</p>
      <p class="text-sm text-gray-500">{{ t('admin.groups.autoPause429.hint') }}</p>
    </div>
    <template #footer>
      <button class="btn btn-secondary" :disabled="saving" @click="close">{{ t('common.cancel') }}</button>
      <button class="btn btn-primary" :disabled="loading || saving || !policy || !valid" @click="save">{{ t('common.save') }}</button>
    </template>
  </BaseDialog>
</template>

<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import BaseDialog from '@/components/common/BaseDialog.vue'
import { getAutoPause429, setAutoPause429, type AutoPause429Policy } from '@/api/admin/groups'
import type { AdminGroup } from '@/types'

const props = defineProps<{ show: boolean; group: AdminGroup | null }>()
const emit = defineEmits<{ close: [] }>()
const { t } = useI18n()
const policy = ref<AutoPause429Policy | null>(null)
const enabled = ref(false)
const windowSeconds = ref(60)
const failureThreshold = ref(500)
const quotaThreshold = ref(50)
const valid = computed(() => Number.isInteger(windowSeconds.value) && windowSeconds.value >= 10 && windowSeconds.value <= 600 && Number.isInteger(failureThreshold.value) && failureThreshold.value >= 1 && failureThreshold.value <= 10000 && Number.isInteger(quotaThreshold.value) && quotaThreshold.value >= 1 && quotaThreshold.value <= 100)
function loadPolicy(value: AutoPause429Policy) {
 policy.value = value
 enabled.value = value.enabled
 windowSeconds.value = value.window_seconds
 failureThreshold.value = value.failure_threshold
 quotaThreshold.value = value.quota_threshold
}
const loading = ref(false)
const saving = ref(false)
const error = ref('')
let generation = 0

watch(() => [props.show, props.group?.id] as const, async ([show, id]) => {
  const current = ++generation
  policy.value = null
  enabled.value = false
  error.value = ''
  loading.value = false
  if (!show || !id) return
  loading.value = true
  try {
    const result = await getAutoPause429(id)
    if (current !== generation) return
    loadPolicy(result)
  } catch {
    if (current === generation) error.value = t('admin.groups.autoPause429.loadFailed')
  } finally {
    if (current === generation) loading.value = false
  }
}, { immediate: true })

function close() {
  if (!saving.value) emit('close')
}

async function save() {
  if (!props.group || !policy.value || saving.value || !valid.value) return
  const id = props.group.id
  const current = generation
  saving.value = true
  error.value = ''
  try {
    await setAutoPause429(id, { enabled: enabled.value, revision: policy.value.revision, window_seconds: windowSeconds.value, failure_threshold: failureThreshold.value, quota_threshold: quotaThreshold.value })
    if (current === generation) emit('close')
  } catch (cause: unknown) {
    if (current === generation) {
      const status = (cause as { response?: { status?: number } })?.response?.status
      error.value = t(status === 409 ? 'admin.groups.autoPause429.conflict' : 'admin.groups.autoPause429.saveFailed')
      // A timeout may follow a committed write. Reload before retrying a revision.
      policy.value = null
      try {
        const latest = await getAutoPause429(id)
        if (current === generation) {
          loadPolicy(latest)
        }
      } catch { /* Keep saving disabled until the dialog is reopened. */ }
    }
  } finally {
    saving.value = false
  }
}
</script>
