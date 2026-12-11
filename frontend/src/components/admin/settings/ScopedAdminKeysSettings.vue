<template>
  <section class="card" data-testid="scoped-admin-keys">
    <div class="border-b border-gray-100 px-6 py-4 dark:border-dark-700">
      <h2 class="text-lg font-semibold text-gray-900 dark:text-white">{{ text('title') }}</h2>
      <p class="mt-1 text-sm text-gray-500 dark:text-gray-400">{{ text('description') }}</p>
    </div>
    <div class="space-y-5 p-6">
      <p v-if="error" role="alert" class="text-sm text-red-600 dark:text-red-400">{{ error }}</p>
      <div class="flex flex-wrap gap-3">
        <button type="button" class="btn btn-primary" :disabled="loading || busy || !loaded" data-testid="open-create" @click="openCreate">{{ text('create') }}</button>
        <button type="button" class="btn btn-secondary" :disabled="loading || busy" @click="load">{{ t('common.refresh') }}</button>
      </div>
      <p v-if="loading" class="text-sm text-gray-500">{{ t('common.loading') }}</p>
      <div v-if="newKey" class="space-y-3 rounded-lg border border-green-200 bg-green-50 p-4 dark:border-green-800 dark:bg-green-900/20" aria-live="polite">
        <p class="text-sm text-green-700 dark:text-green-300">{{ text('shownOnce') }}</p>
        <code data-testid="new-key" class="block select-all break-all rounded bg-white p-3 text-sm dark:bg-dark-800">{{ newKey }}</code>
        <div class="flex gap-3">
          <button type="button" class="btn btn-primary btn-sm" @click="copyToClipboard(newKey)">{{ text('copy') }}</button>
          <button type="button" class="btn btn-secondary btn-sm" @click="newKey = ''">{{ text('saved') }}</button>
        </div>
        <p class="text-xs text-gray-600 dark:text-gray-400">{{ text('usage') }}</p>
      </div>
      <fieldset v-if="creating" :disabled="busy" class="space-y-4 rounded-lg border border-gray-200 p-4 dark:border-dark-600">
        <legend class="px-2 font-medium">{{ text('create') }}</legend>
        <label class="block text-sm">{{ text('name') }}
          <input v-model="form.name" data-testid="key-name" class="input mt-1" maxlength="100" autocomplete="off" @keydown.enter.prevent />
        </label>
        <label class="block text-sm">{{ text('note') }}
          <input v-model="form.description" class="input mt-1" maxlength="1000" @keydown.enter.prevent />
        </label>
        <div class="grid gap-4 md:grid-cols-2">
          <label class="block text-sm">{{ text('expiry') }}
            <input v-model="form.expiry" data-testid="expiry" type="datetime-local" class="input mt-1" @keydown.enter.prevent />
          </label>
          <label class="block text-sm">{{ text('ips') }}
            <textarea v-model="form.ips" data-testid="allowed-ips" class="input mt-1" rows="2" :placeholder="text('ipsHint')" />
          </label>
        </div>
        <label class="flex items-center gap-2 text-sm">
          <input v-model="form.fullAccess" data-testid="full-access" type="checkbox" />{{ text('fullAccess') }}
        </label>
        <label v-if="form.fullAccess" class="flex items-start gap-2 rounded bg-amber-50 p-3 text-sm text-amber-800 dark:bg-amber-900/20 dark:text-amber-200">
          <input v-model="form.confirmFullAccess" data-testid="confirm-full-access" type="checkbox" class="mt-1" />{{ text('confirmFullAccess') }}
        </label>
        <template v-else>
          <p class="text-sm text-gray-500">{{ text('permissionHint') }}</p>
          <div class="grid max-h-80 gap-2 overflow-auto rounded border border-gray-200 p-3 dark:border-dark-600 md:grid-cols-2">
            <label v-for="permission in permissions" :key="permission.id" class="flex items-start gap-2 text-sm">
              <input v-model="form.permissions" type="checkbox" :value="permission.id" :data-permission="permission.id" class="mt-1" />
              <span>{{ permission.label }}<span class="ml-1 text-xs text-gray-500">({{ permission.scope === 'global' ? text('global') : text('scoped') }})</span></span>
            </label>
          </div>
          <fieldset v-if="resourcePermissions.length" class="space-y-3 rounded border border-gray-200 p-3 dark:border-dark-600">
            <legend class="px-2 text-sm">{{ text('resourceScope') }}</legend>
            <label class="flex items-center gap-2 text-sm"><input v-model="form.allGroups" data-testid="all-groups" type="checkbox" />{{ text('allGroups') }}</label>
            <label v-if="!form.allGroups" class="block text-sm">{{ text('groupIds') }}
              <input v-model="form.groupIds" data-testid="group-ids" class="input mt-1" placeholder="1, 2, 3" @keydown.enter.prevent />
            </label>
            <label class="flex items-center gap-2 text-sm"><input v-model="form.includeUngrouped" data-testid="ungrouped" type="checkbox" />{{ text('ungrouped') }}</label>
            <div class="space-y-2">
              <p class="text-sm">{{ text('accountTypes') }}</p>
              <div class="flex flex-wrap gap-3">
                <label v-for="kind in accountTypes" :key="kind" class="flex items-center gap-1 text-sm"><input v-model="form.accountTypes" type="checkbox" :value="kind" />{{ kind }}</label>
              </div>
            </div>
            <label class="block text-sm">{{ text('platforms') }}
              <input v-model="form.platforms" data-testid="platforms" class="input mt-1" placeholder="openai, anthropic, gemini" @keydown.enter.prevent />
            </label>
          </fieldset>
        </template>
        <div class="flex gap-3">
          <button type="button" class="btn btn-primary" data-testid="submit-key" :disabled="!canCreate || busy" @click="create">{{ busy ? text('creating') : text('create') }}</button>
          <button type="button" class="btn btn-secondary" @click="creating = false">{{ t('common.cancel') }}</button>
        </div>
      </fieldset>
      <p v-if="loaded && !items.length" class="text-sm text-gray-500">{{ text('empty') }}</p>
      <div v-for="item in items" :key="item.id" class="space-y-2 rounded-lg border border-gray-200 p-4 dark:border-dark-600">
        <div class="flex flex-wrap items-center justify-between gap-3">
          <div>
            <p class="font-medium">{{ item.name }} <span class="text-xs text-gray-500">{{ status(item) }}</span></p>
            <code class="text-xs text-gray-500">{{ item.key_prefix }}…</code>
          </div>
          <div v-if="!item.revoked_at" class="flex gap-2">
            <button type="button" class="btn btn-secondary btn-sm" :disabled="busy" @click="rotate(item)">{{ text('rotate') }}</button>
            <button type="button" class="btn btn-secondary btn-sm text-red-600" :disabled="busy" @click="revoke(item)">{{ text('revoke') }}</button>
          </div>
        </div>
        <p class="text-sm text-gray-500">{{ item.policy.full_access ? text('fullAccess') : text('restricted') }} · {{ item.expires_at ? new Date(item.expires_at).toLocaleString() : text('noExpiry') }}</p>
        <p v-if="item.description" class="text-sm text-gray-500">{{ item.description }}</p>
      </div>
    </div>
    <TotpStepUpDialog :controller="stepUp" />
  </section>
</template>

<script setup lang="ts">
import { computed, onMounted, reactive, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { createScopedAdminKey, listScopedAdminKeys, revokeScopedAdminKey, rotateScopedAdminKey, type AdminKeyPermission, type ScopedAdminKey, type ScopedAdminKeyInput } from '@/api/admin/scopedAdminKeys'
import { useStepUp, isStepUpCancelled, isStepUpBlocked, stepUpBlockReason } from '@/composables/useStepUp'
import { useClipboard } from '@/composables/useClipboard'
import TotpStepUpDialog from '@/components/auth/TotpStepUpDialog.vue'
import { extractApiErrorMessage } from '@/utils/apiError'

const { t } = useI18n()
const text = (key: string) => t(`admin.settings.scopedAdminKeys.${key}`)
const stepUp = useStepUp()
const { copyToClipboard } = useClipboard()
const loading = ref(false)
const loaded = ref(false)
const busy = ref(false)
const creating = ref(false)
const error = ref('')
const newKey = ref('')
const items = ref<ScopedAdminKey[]>([])
const permissions = ref<AdminKeyPermission[]>([])
const accountTypes = ['oauth', 'setup-token', 'apikey', 'upstream', 'bedrock', 'service_account']
const blankForm = () => ({ name: '', description: '', expiry: '', ips: '', fullAccess: false, confirmFullAccess: false, permissions: [] as string[], allGroups: false, groupIds: '', includeUngrouped: false, accountTypes: ['oauth'], platforms: '' })
const form = reactive(blankForm())
const split = (value: string) => [...new Set(value.split(/[\s,，]+/).filter(Boolean))]
const resourcePermissions = computed(() => permissions.value.filter(p => p.scope !== 'global' && form.permissions.includes(p.id)).map(p => p.id))
const globalPermissions = computed(() => permissions.value.filter(p => p.scope === 'global' && form.permissions.includes(p.id)).map(p => p.id))
const groups = computed(() => split(form.groupIds).map(Number))
const expiryValid = computed(() => !form.expiry || (Number.isFinite(Date.parse(form.expiry)) && Date.parse(form.expiry) > Date.now()))
const scopeValid = computed(() => !resourcePermissions.value.length || (
  form.accountTypes.length > 0 && (form.allGroups || form.includeUngrouped || groups.value.length > 0) &&
  (form.allGroups || groups.value.every(id => Number.isSafeInteger(id) && id > 0))
))
const canCreate = computed(() => loaded.value && !!form.name.trim() && expiryValid.value && (form.fullAccess ? form.confirmFullAccess : (resourcePermissions.value.length + globalPermissions.value.length > 0 && scopeValid.value)))
function report(e: unknown) {
  if (isStepUpCancelled(e)) return
  error.value = isStepUpBlocked(e)
    ? t(stepUpBlockReason(e) === 'STEP_UP_ADMIN_API_KEY_FORBIDDEN' ? 'stepUp.adminApiKeyForbidden' : 'stepUp.notEnabled')
    : extractApiErrorMessage(e, text('failed'))
}
async function load() {
  loading.value = true
  error.value = ''
  try {
    const data = await listScopedAdminKeys()
    items.value = data.items ?? []
    permissions.value = data.permissions
    loaded.value = true
  } catch (e) { loaded.value = false; report(e) }
  finally { loading.value = false }
}
function openCreate() {
  Object.assign(form, blankForm())
  creating.value = true
  error.value = ''
}
async function create() {
  if (!canCreate.value || busy.value) return
  const input: ScopedAdminKeyInput = {
    name: form.name.trim(), description: form.description.trim(), enabled: true,
    expires_at: form.expiry ? new Date(form.expiry).toISOString() : null,
    allowed_ips: split(form.ips), confirm_full_access: form.fullAccess && form.confirmFullAccess,
    policy: { full_access: form.fullAccess, global_permissions: form.fullAccess ? [] : [...globalPermissions.value], rules: form.fullAccess || !resourcePermissions.value.length ? [] : [{ permissions: [...resourcePermissions.value], all_groups: form.allGroups, group_ids: form.allGroups ? [] : [...groups.value], include_ungrouped: form.includeUngrouped, account_types: [...form.accountTypes], platforms: split(form.platforms) }] }
  }
  busy.value = true
  error.value = ''
  try {
    const result = await stepUp.run(() => createScopedAdminKey(input))
    newKey.value = result.key
    items.value = [result.item, ...items.value]
    creating.value = false
  } catch (e) { report(e) }
  finally { busy.value = false }
}
async function rotate(item: ScopedAdminKey) {
  if (busy.value || !window.confirm(text('rotateConfirm'))) return
  busy.value = true; error.value = ''
  try {
    const result = await stepUp.run(() => rotateScopedAdminKey(item.id))
    newKey.value = result.key
    items.value = items.value.map(i => i.id === item.id ? result.item : i)
  } catch (e) { report(e) }
  finally { busy.value = false }
}
async function revoke(item: ScopedAdminKey) {
  if (busy.value || !window.confirm(text('revokeConfirm'))) return
  busy.value = true; error.value = ''
  try {
    await stepUp.run(() => revokeScopedAdminKey(item.id))
    if (newKey.value.startsWith(`${item.key_prefix}_`)) newKey.value = ''
    await load()
  } catch (e) { report(e) }
  finally { busy.value = false }
}
function status(item: ScopedAdminKey) {
  if (item.revoked_at) return text('revoked')
  if (item.expires_at && Date.parse(item.expires_at) <= Date.now()) return text('expired')
  return item.enabled ? text('enabled') : text('disabled')
}
onMounted(load)
</script>
