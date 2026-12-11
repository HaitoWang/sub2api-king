<template>
  <BaseDialog :show="show" :title="t('admin.groups.degradeCheck.title')" @close="close">
    <div class="space-y-4">
      <div class="flex items-center justify-between gap-2">
        <p class="font-medium text-gray-900 dark:text-white">{{ group?.name }}</p>
        <span
          class="inline-flex items-center rounded-full bg-blue-50 px-2.5 py-0.5 text-xs font-medium text-blue-700 dark:bg-blue-900/30 dark:text-blue-300"
        >
          {{ t('admin.groups.degradeCheck.methodBadge') }}
        </span>
      </div>
      <p class="text-sm text-gray-600 dark:text-gray-400">
        {{ t('admin.groups.degradeCheck.description') }}
      </p>

      <p v-if="loading" role="status" class="text-sm text-gray-500">{{ t('common.loading') }}</p>
      <p v-if="error" role="alert" class="rounded-lg bg-red-50 px-3 py-2 text-sm text-red-700 dark:bg-red-900/20 dark:text-red-300">
        {{ error }}
      </p>
      <p v-if="notice" role="status" class="rounded-lg bg-emerald-50 px-3 py-2 text-sm text-emerald-700 dark:bg-emerald-900/20 dark:text-emerald-300">
        {{ notice }}
      </p>

      <!-- Enable toggle -->
      <label class="flex items-center gap-3 text-sm font-medium text-gray-900 dark:text-gray-100">
        <input
          v-model="enabled"
          data-testid="degrade-enabled"
          type="checkbox"
          class="h-4 w-4 rounded border-gray-300 text-primary-600 focus:ring-primary-500"
          :disabled="loading || saving || running || !policy"
        />
        {{ t('admin.groups.degradeCheck.enable') }}
      </label>

      <!-- Interval minutes -->
      <div class="space-y-2 rounded-lg border border-gray-200 p-3 dark:border-dark-600">
        <label class="block text-sm font-medium text-gray-800 dark:text-gray-200">
          {{ t('admin.groups.degradeCheck.intervalLabel') }}
          <input
            v-model.number="intervalMinutes"
            data-testid="degrade-interval"
            type="number"
            min="0"
            max="1440"
            step="1"
            class="input mt-1.5 w-full"
            :disabled="loading || saving || running || !policy"
          />
        </label>
        <div class="flex flex-wrap items-center gap-1.5">
          <button
            v-for="preset in intervalPresets"
            :key="preset"
            type="button"
            :data-testid="`degrade-preset-${preset}`"
            class="rounded-md border px-2 py-0.5 text-xs transition-colors"
            :class="
              intervalMinutes === preset
                ? 'border-primary-500 bg-primary-50 text-primary-700 dark:bg-primary-900/30 dark:text-primary-300'
                : 'border-gray-200 text-gray-600 hover:bg-gray-100 dark:border-dark-600 dark:text-gray-300 dark:hover:bg-dark-700'
            "
            :disabled="loading || saving || running || !policy"
            @click="intervalMinutes = preset"
          >
            {{
              preset === 0
                ? t('admin.groups.degradeCheck.presetOff')
                : t('admin.groups.degradeCheck.presetMinutes', { minutes: preset })
            }}
          </button>
        </div>
        <p class="text-xs text-gray-500 dark:text-gray-400">
          {{ t('admin.groups.degradeCheck.intervalHint') }}
        </p>
      </div>

      <!-- Handling policy for degraded accounts -->
      <div class="space-y-2 rounded-lg border border-gray-200 p-3 dark:border-dark-600">
        <p class="text-sm font-medium text-gray-800 dark:text-gray-200">
          {{ t('admin.groups.degradeCheck.actionLabel') }}
        </p>
        <div class="grid grid-cols-1 gap-2 sm:grid-cols-2">
          <label
            class="flex cursor-pointer items-start gap-2.5 rounded-lg border p-2.5 text-sm transition-colors"
            :class="
              !autoPause
                ? 'border-primary-500 bg-primary-50/60 dark:bg-primary-900/20'
                : 'border-gray-200 hover:bg-gray-50 dark:border-dark-600 dark:hover:bg-dark-700/60'
            "
          >
            <input
              v-model="autoPause"
              data-testid="degrade-action-mark-only"
              type="radio"
              :value="false"
              class="mt-0.5"
              :disabled="loading || saving || running || !policy"
            />
            <div>
              <div class="font-medium text-gray-900 dark:text-white">
                {{ t('admin.groups.degradeCheck.actionMarkOnly') }}
              </div>
              <div class="text-xs text-gray-500 dark:text-gray-400">
                {{ t('admin.groups.degradeCheck.actionMarkOnlyDesc') }}
              </div>
            </div>
          </label>
          <label
            class="flex cursor-pointer items-start gap-2.5 rounded-lg border p-2.5 text-sm transition-colors"
            :class="
              autoPause
                ? 'border-orange-500 bg-orange-50/70 dark:bg-orange-950/30'
                : 'border-gray-200 hover:bg-gray-50 dark:border-dark-600 dark:hover:bg-dark-700/60'
            "
          >
            <input
              v-model="autoPause"
              data-testid="degrade-action-pause"
              type="radio"
              :value="true"
              class="mt-0.5"
              :disabled="loading || saving || running || !policy"
            />
            <div>
              <div class="font-medium text-gray-900 dark:text-white">
                {{ t('admin.groups.degradeCheck.actionPause') }}
              </div>
              <div class="text-xs text-gray-500 dark:text-gray-400">
                {{ t('admin.groups.degradeCheck.actionPauseDesc') }}
              </div>
            </div>
          </label>
        </div>
      </div>

      <p v-if="policy && !valid" role="alert" class="text-sm text-red-600">
        {{ t('admin.groups.degradeCheck.invalid') }}
      </p>

      <!-- Runtime status & manual run -->
      <div v-if="policy" class="space-y-2 rounded-lg bg-gray-50 p-3 text-xs dark:bg-dark-800/70">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <span class="font-medium text-gray-700 dark:text-gray-200">
            {{ t('admin.groups.degradeCheck.statusTitle') }}
          </span>
          <span v-if="runtimeStatus?.running || running" class="font-medium text-primary-600 dark:text-primary-400">
            {{ t('admin.groups.degradeCheck.running') }}
          </span>
          <span v-else-if="runtimeStatus?.next_run_at" class="text-gray-500 dark:text-gray-400">
            {{ t('admin.groups.degradeCheck.nextRunAt', { time: formatDateTime(runtimeStatus.next_run_at) }) }}
          </span>
          <span v-else class="text-gray-500 dark:text-gray-400">
            {{ t('admin.groups.degradeCheck.autoOff') }}
          </span>
        </div>

        <div v-if="runtimeStatus?.last_run" class="space-y-1.5 text-gray-600 dark:text-gray-300">
          <div class="flex flex-wrap items-center gap-x-3 gap-y-1">
            <span>{{ t('admin.groups.degradeCheck.lastRunAt', { time: formatDateTime(runtimeStatus.last_run.finished_at) }) }}</span>
            <span>{{ t('admin.groups.degradeCheck.summaryCounts', {
              total: runtimeStatus.last_run.total,
              normal: runtimeStatus.last_run.normal,
              degraded: runtimeStatus.last_run.degraded,
              paused: runtimeStatus.last_run.paused,
              inconclusive: runtimeStatus.last_run.inconclusive
            }) }}</span>
          </div>
          <div
            v-if="runtimeStatus.last_run.degraded_accounts && runtimeStatus.last_run.degraded_accounts.length > 0"
            class="max-h-28 overflow-y-auto rounded border border-orange-200 bg-orange-50/70 p-2 text-[11px] text-orange-900 dark:border-orange-800/60 dark:bg-orange-950/30 dark:text-orange-200"
          >
            <div v-for="item in runtimeStatus.last_run.degraded_accounts" :key="item.account_id" class="truncate">
              #{{ item.account_id }} {{ item.account_name }} · {{ item.message }}
              <span v-if="item.paused" class="ml-1 font-semibold">[{{ t('admin.groups.degradeCheck.pausedTag') }}]</span>
            </div>
          </div>
        </div>
        <p v-else class="text-gray-500 dark:text-gray-400">
          {{ t('admin.groups.degradeCheck.neverRun') }}
        </p>
        <p
          data-testid="degrade-interception-counts"
          class="flex flex-wrap gap-x-3 gap-y-1 text-gray-700 tabular-nums dark:text-gray-200"
          :title="t('admin.groups.degradeCheck.interceptionHint')"
        >
          <template v-if="interceptionStats">
            <span>{{ t('admin.groups.degradeCheck.interceptedTotal', { count: interceptionStats.total_accounts }) }}</span>
            <span>{{ t('admin.groups.degradeCheck.interceptedToday', { count: interceptionStats.today_accounts }) }}</span>
          </template>
          <span v-else class="text-gray-500 dark:text-gray-400">{{ t('admin.groups.degradeCheck.interceptionsUnavailable') }}</span>
        </p>

        <div class="flex flex-wrap items-center justify-between gap-2 pt-1">
          <label class="flex items-center gap-2 text-xs text-gray-600 dark:text-gray-300">
            <input v-model="includePaused" type="checkbox" :disabled="running || saving" />
            {{ t('admin.groups.degradeCheck.includePaused') }}
          </label>
          <button
            type="button"
            data-testid="degrade-run-now"
            class="btn btn-secondary btn-sm"
            :disabled="loading || saving || running || !canRunNow"
            :title="!policy.enabled ? t('admin.groups.degradeCheck.enableFirstHint') : isDirty ? t('admin.groups.degradeCheck.saveFirstHint') : ''"
            @click="runNow"
          >
            {{ running ? t('admin.groups.degradeCheck.running') : t('admin.groups.degradeCheck.runNow') }}
          </button>
        </div>
      </div>

      <p class="text-xs text-gray-500 dark:text-gray-400">
        {{ t('admin.groups.degradeCheck.hint') }}
      </p>
    </div>

    <template #footer>
      <button class="btn btn-secondary" :disabled="saving || running" @click="close">
        {{ t('common.cancel') }}
      </button>
      <button
        class="btn btn-primary"
        :disabled="loading || saving || running || !policy || !valid"
        @click="save"
      >
        {{ t('common.save') }}
      </button>
    </template>
  </BaseDialog>
</template>

<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import BaseDialog from '@/components/common/BaseDialog.vue'
import {
  getGroupDegradeCheck,
  setGroupDegradeCheck,
  runGroupDegradeCheck,
  type GroupDegradeCheckPolicy,
  type GroupDegradeCheckRuntimeStatus,
  type GroupDegradeCheckState
} from '@/api/admin/groups'
import { formatDateTime } from '@/utils/format'
import type { AdminGroup } from '@/types'

const props = defineProps<{ show: boolean; group: AdminGroup | null }>()
const emit = defineEmits<{ close: [] }>()
const { t } = useI18n()

const intervalPresets = [0, 5, 15, 30, 60]

const policy = ref<GroupDegradeCheckPolicy | null>(null)
const runtimeStatus = ref<GroupDegradeCheckRuntimeStatus | null>(null)
const interceptionStats = ref<GroupDegradeCheckState['interception_stats']>(null)
const enabled = ref(false)
const intervalMinutes = ref(0)
const autoPause = ref(false)
const includePaused = ref(false)

const loading = ref(false)
const saving = ref(false)
const running = ref(false)
const error = ref('')
const notice = ref('')
let generation = 0

const valid = computed(
  () =>
    Number.isInteger(intervalMinutes.value) &&
    intervalMinutes.value >= 0 &&
    intervalMinutes.value <= 1440
)

const isDirty = computed(() => {
  if (!policy.value) return false
  return (
    enabled.value !== policy.value.enabled ||
    intervalMinutes.value !== policy.value.interval_minutes ||
    autoPause.value !== policy.value.auto_pause
  )
})

const canRunNow = computed(() => !!policy.value && policy.value.enabled && !isDirty.value)

function applyState({ policy: p, status, interception_stats }: GroupDegradeCheckState) {
  policy.value = p
  runtimeStatus.value = status
  interceptionStats.value = interception_stats ?? null
  enabled.value = p.enabled
  intervalMinutes.value = p.interval_minutes
  autoPause.value = p.auto_pause
}

watch(
  () => [props.show, props.group?.id] as const,
  async ([show, id]) => {
    const current = ++generation
    policy.value = null
    runtimeStatus.value = null
    interceptionStats.value = null
    enabled.value = false
    intervalMinutes.value = 0
    autoPause.value = false
    includePaused.value = false
    error.value = ''
    notice.value = ''
    loading.value = false
    saving.value = false
    running.value = false
    if (!show || !id) return
    loading.value = true
    try {
      const result = await getGroupDegradeCheck(id)
      if (current !== generation) return
      applyState(result)
    } catch {
      if (current === generation) error.value = t('admin.groups.degradeCheck.loadFailed')
    } finally {
      if (current === generation) loading.value = false
    }
  },
  { immediate: true }
)

function close() {
  if (!saving.value && !running.value) emit('close')
}

async function save() {
  if (!props.group || !policy.value || saving.value || running.value || !valid.value) return
  const id = props.group.id
  const current = generation
  saving.value = true
  error.value = ''
  notice.value = ''
  try {
    const updated = await setGroupDegradeCheck(id, {
      enabled: enabled.value,
      interval_minutes: intervalMinutes.value,
      auto_pause: autoPause.value,
      revision: policy.value.revision
    })
    if (current !== generation) return
    applyState(updated)
    notice.value = t('admin.groups.degradeCheck.saved')
  } catch (cause: unknown) {
    if (current === generation) {
      const status = (cause as { response?: { status?: number } })?.response?.status
      error.value = t(
        status === 409
          ? 'admin.groups.degradeCheck.conflict'
          : 'admin.groups.degradeCheck.saveFailed'
      )
      policy.value = null
      try {
        const latest = await getGroupDegradeCheck(id)
        if (current === generation) {
          applyState(latest)
        }
      } catch {
        /* Keep saving disabled until dialog is reopened. */
      }
    }
  } finally {
    if (current === generation) saving.value = false
  }
}

async function runNow() {
  if (!props.group || !canRunNow.value || running.value || saving.value) return
  const id = props.group.id
  const current = generation
  running.value = true
  error.value = ''
  notice.value = ''
  try {
    const res = await runGroupDegradeCheck(id, includePaused.value)
    if (current !== generation) return
    applyState(res)
    notice.value = t('admin.groups.degradeCheck.runCompleted', {
      total: res.summary.total,
      degraded: res.summary.degraded,
      paused: res.summary.paused
    })
  } catch (cause: unknown) {
    if (current === generation) {
      const status = (cause as { response?: { status?: number } })?.response?.status
      error.value = t(
        status === 409
          ? 'admin.groups.degradeCheck.alreadyRunning'
          : 'admin.groups.degradeCheck.runFailed'
      )
    }
  } finally {
    if (current === generation) running.value = false
  }
}
</script>
