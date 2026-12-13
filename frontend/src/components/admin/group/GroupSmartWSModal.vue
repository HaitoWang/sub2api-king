<template>
  <BaseDialog :show="show" :title="t('admin.groups.smartWS.title')" @close="close">
    <div class="space-y-4">
      <p class="font-medium text-gray-900 dark:text-white">{{ group?.name }}</p>
      <p class="text-sm text-gray-600 dark:text-gray-400">{{ t('admin.groups.smartWS.description') }}</p>
      <p v-if="loading" role="status">{{ t('common.loading') }}</p>
      <p v-if="error" role="alert" class="text-sm text-red-600">{{ error }}</p>
      <label class="flex items-center gap-3 text-sm">
        <input v-model="enabled" type="checkbox" :disabled="loading || saving || !policy" />
        {{ t('admin.groups.smartWS.enable') }}
      </label>
      <p class="text-sm text-gray-500">{{ t('admin.groups.smartWS.hint') }}</p>
      <div v-if="policy?.runtime?.prewarm_target != null" data-testid="prewarm-stats" class="rounded-lg bg-gray-50 p-3 text-sm dark:bg-dark-800">
        <p class="font-medium">{{ t('admin.groups.smartWS.prewarmTitle') }}</p>
        <p class="mt-1 text-xs text-gray-500">{{ t('admin.groups.smartWS.prewarmHint', { count: policy.runtime.prewarm_target }) }}</p>
        <dl class="mt-3 grid grid-cols-2 gap-3 sm:grid-cols-4">
          <div v-for="item in prewarmMetrics" :key="item.label">
            <dt class="text-xs text-gray-500">{{ item.label }}</dt>
            <dd class="mt-1 font-semibold tabular-nums">{{ item.count.toLocaleString() }}</dd>
          </div>
        </dl>
      </div>
    </div>
    <template #footer>
      <button class="btn btn-secondary" :disabled="saving" @click="close">{{ t('common.cancel') }}</button>
      <button class="btn btn-primary" :disabled="loading || saving || !policy" @click="save">{{ t('common.save') }}</button>
    </template>
  </BaseDialog>
</template>

<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import BaseDialog from '@/components/common/BaseDialog.vue'
import { getSmartWS, setSmartWS, type SmartWSPolicy } from '@/api/admin/groups'
import type { AdminGroup } from '@/types'

const props = defineProps<{ show: boolean; group: AdminGroup | null }>()
const emit = defineEmits<{ close: [] }>()
const { t } = useI18n()
const policy = ref<SmartWSPolicy | null>(null)
const enabled = ref(false)
const loading = ref(false)
const saving = ref(false)
const error = ref('')
const prewarmMetrics = computed(() => [
  { label: t('admin.groups.smartWS.ready'), count: policy.value?.runtime?.prewarm_ready ?? 0 },
  { label: t('admin.groups.smartWS.connecting'), count: policy.value?.runtime?.prewarm_connecting ?? 0 },
  { label: t('admin.groups.smartWS.claimed'), count: policy.value?.runtime?.prewarm_claimed ?? 0 },
  { label: t('admin.groups.smartWS.failed'), count: policy.value?.runtime?.prewarm_failed ?? 0 },
  { label: t('admin.groups.smartWS.tlsReady'), count: policy.value?.runtime?.prewarm_tls_ready ?? 0 },
  { label: t('admin.groups.smartWS.tlsClaimed'), count: policy.value?.runtime?.prewarm_tls_claimed ?? 0 },
  { label: t('admin.groups.smartWS.opened'), count: policy.value?.runtime?.prewarm_opened ?? 0 },
  { label: t('admin.groups.smartWS.refused'), count: policy.value?.runtime?.prewarm_refused ?? 0 },
  { label: t('admin.groups.smartWS.available'), count: policy.value?.runtime?.idle_reuse_available ?? 0 },
  { label: t('admin.groups.smartWS.eligible'), count: policy.value?.runtime?.idle_reuse_eligible ?? 0 },
  { label: t('usage.wsIdleReused'), count: policy.value?.runtime?.idle_reuse_hits ?? 0 },
  { label: t('usage.wsReused'), count: policy.value?.runtime?.exact_reuse_hits ?? 0 },
])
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
    const result = await getSmartWS(id)
    if (current !== generation) return
    policy.value = result
    enabled.value = result.enabled
  } catch {
    if (current === generation) error.value = t('admin.groups.smartWS.loadFailed')
  } finally {
    if (current === generation) loading.value = false
  }
}, { immediate: true })

function close() {
  if (!saving.value) emit('close')
}

async function save() {
  if (!props.group || !policy.value || saving.value) return
  const id = props.group.id
  const current = generation
  saving.value = true
  error.value = ''
  try {
    await setSmartWS(id, { enabled: enabled.value, revision: policy.value.revision })
    if (current === generation) emit('close')
  } catch (cause: unknown) {
    if (current === generation) {
      const status = (cause as { response?: { status?: number } })?.response?.status
      error.value = t(status === 409 ? 'admin.groups.smartWS.conflict' : 'admin.groups.smartWS.saveFailed')
      // A timeout may follow a committed write. Reload before retrying a revision.
      policy.value = null
      try {
        const latest = await getSmartWS(id)
        if (current === generation) {
          policy.value = latest
          enabled.value = latest.enabled
        }
      } catch { /* Keep saving disabled until the dialog is reopened. */ }
    }
  } finally {
    saving.value = false
  }
}
</script>
