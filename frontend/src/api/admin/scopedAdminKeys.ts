import apiClient from '../client'

export interface AdminKeyPermission {
  id: string
  label: string
  category: string
  scope: 'account' | 'group' | 'global'
}
export interface AdminKeyRule {
  permissions: string[]
  group_ids: number[]
  all_groups: boolean
  include_ungrouped: boolean
  account_types: string[]
  platforms: string[]
}
export interface ScopedAdminKeyInput {
  name: string
  description: string
  enabled: boolean
  expires_at: string | null
  allowed_ips: string[]
  confirm_full_access: boolean
  policy: { full_access: boolean; rules: AdminKeyRule[]; global_permissions: string[] }
}
export interface ScopedAdminKey extends ScopedAdminKeyInput {
  id: string
  key_prefix: string
  created_at: string
  last_used_at: string | null
  revoked_at: string | null
}
const endpoint = '/admin/settings/admin-api-keys'
export async function listScopedAdminKeys() {
  const { data } = await apiClient.get<{ items: ScopedAdminKey[] | null; permissions: AdminKeyPermission[] }>(endpoint)
  return data
}
export async function createScopedAdminKey(input: ScopedAdminKeyInput) {
  const { data } = await apiClient.post<{ key: string; item: ScopedAdminKey }>(endpoint, input)
  return data
}
export async function rotateScopedAdminKey(id: string) {
  const { data } = await apiClient.post<{ key: string; item: ScopedAdminKey }>(`${endpoint}/${encodeURIComponent(id)}/rotate`)
  return data
}
export async function revokeScopedAdminKey(id: string) {
  await apiClient.delete(`${endpoint}/${encodeURIComponent(id)}`)
}
