<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from 'vue'
import { HttpError, type HttpOptions } from '../../api/http'
import {
  deleteDockerConnection,
  listDockerConnections,
  saveDockerConnection,
  testDockerConnection,
  type DockerConnection,
  type DockerConnectionInput,
  type DockerTestResult,
} from '../../api/docker'
import { usePermissionStore } from '../../stores/permissions'
import { useSessionStore } from '../../stores/session'
import { useEscapeKey } from '../../composables/useEscapeKey'

const permissions = usePermissionStore()
const session = useSessionStore()

let generation = 0
let request = new AbortController()
const loadState = ref<'idle' | 'loading' | 'error'>('idle')
const loadError = ref('')
const connections = ref<DockerConnection[]>([])
const visibleConnections = computed(() => connections.value)

const modalOpen = ref(false)
const modalMode = ref<'add' | 'edit'>('add')
const editingId = ref<string | null>(null)
const form = ref<DockerConnectionInput>({ name: '', endpoint: 'tcp://build-dind:2375', enabled: true, default: false })
const formErrors = ref({ name: '', endpoint: '' })
const formBanner = ref('')
const formSubmitting = ref(false)

const deleteModalOpen = ref(false)
const deleting = ref<DockerConnection | null>(null)
const deleteSubmitting = ref(false)
const deleteBanner = ref('')

const testingId = ref<string | null>(null)
const testResults = ref<Record<string, DockerTestResult>>({})

function requestOptions(): HttpOptions {
  return {
    signal: request.signal,
    headers: session.user?.multiTenant ? { 'X-Pipewright-Team': permissions.activeTeam } : undefined,
    throwOnUnauthorized: true,
  }
}

function errorMessage(error: unknown, fallback: string): string {
  if (error instanceof HttpError) return error.apiError?.message ?? fallback
  return fallback
}

async function load(): Promise<void> {
  const current = generation
  loadState.value = 'loading'
  loadError.value = ''
  try {
    connections.value = await listDockerConnections(requestOptions())
    if (current === generation) loadState.value = 'idle'
  } catch (error) {
    if (current !== generation) return
    connections.value = []
    loadError.value = errorMessage(error, '读取 Docker 连接失败，请稍后重试。')
    loadState.value = 'error'
  }
}

function resetForm(): void {
  form.value = { name: '', endpoint: 'tcp://build-dind:2375', enabled: true, default: false }
  formErrors.value = { name: '', endpoint: '' }
  formBanner.value = ''
}

function openAdd(): void {
  modalMode.value = 'add'
  editingId.value = null
  resetForm()
  modalOpen.value = true
}

function openEdit(connection: DockerConnection): void {
  modalMode.value = 'edit'
  editingId.value = connection.id
  form.value = { id: connection.id, name: connection.name, endpoint: connection.endpoint, enabled: connection.enabled, default: connection.default, revision: connection.revision }
  formErrors.value = { name: '', endpoint: '' }
  formBanner.value = ''
  modalOpen.value = true
}

function closeModal(): void {
  if (!formSubmitting.value) modalOpen.value = false
}

function validate(): boolean {
  formErrors.value = { name: '', endpoint: '' }
  let valid = true
  if (!form.value.name.trim()) { formErrors.value.name = '请输入连接名称。'; valid = false }
  if (!form.value.endpoint.trim()) { formErrors.value.endpoint = '请输入 Docker daemon 地址。'; valid = false }
  return valid
}

async function submit(): Promise<void> {
  if (!validate() || formSubmitting.value) return
  const current = generation
  formSubmitting.value = true
  formBanner.value = ''
  try {
    await saveDockerConnection({ ...form.value, name: form.value.name.trim(), endpoint: form.value.endpoint.trim() }, requestOptions())
    modalOpen.value = false
    await load()
  } catch (error) {
    if (current === generation) formBanner.value = errorMessage(error, '保存 Docker 连接失败。')
  } finally {
    formSubmitting.value = false
  }
}

function openDelete(connection: DockerConnection): void {
  deleting.value = connection
  deleteBanner.value = ''
  deleteModalOpen.value = true
}

async function confirmDelete(): Promise<void> {
  if (!deleting.value || deleteSubmitting.value) return
  deleteSubmitting.value = true
  deleteBanner.value = ''
  try {
    await deleteDockerConnection(deleting.value.id, deleting.value.revision, requestOptions())
    deleteModalOpen.value = false
    deleting.value = null
    await load()
  } catch (error) {
    deleteBanner.value = errorMessage(error, '删除失败，连接可能已被其他人修改。')
  } finally {
    deleteSubmitting.value = false
  }
}

async function test(connection: DockerConnection): Promise<void> {
  if (testingId.value) return
  testingId.value = connection.id
  try {
    testResults.value = { ...testResults.value, [connection.id]: await testDockerConnection(connection.id, connection, requestOptions()) }
  } catch (error) {
    testResults.value = { ...testResults.value, [connection.id]: { ok: false, error: errorMessage(error, '测试 Docker 连接失败。') } }
  } finally {
    testingId.value = null
  }
}

useEscapeKey(() => {
  if (modalOpen.value) closeModal()
  else if (deleteModalOpen.value && !deleteSubmitting.value) deleteModalOpen.value = false
})

watch(() => [session.user?.userId, session.user?.multiTenant, permissions.activeTeam], () => {
  request.abort()
  request = new AbortController()
  generation++
  modalOpen.value = false
  deleteModalOpen.value = false
  testResults.value = {}
  if (session.user && (!session.user.multiTenant || permissions.activeTeam)) void load()
}, { immediate: true, flush: 'sync' })

onBeforeUnmount(() => { generation++; request.abort() })
</script>

<template>
  <div class="docker-root settings-page">
    <div class="section-head">
      <div>
        <h2 class="section-title">Docker</h2>
        <p class="section-desc">配置流水线构建和容器任务使用的 Docker daemon。连接凭据暂不配置，适用于当前网络可直接访问的 daemon。</p>
      </div>
      <button class="btn-primary" :disabled="loadState === 'loading'" @click="openAdd"><span aria-hidden="true">＋</span> 添加 Docker 连接</button>
    </div>

    <div v-if="loadState === 'error'" class="banner banner--error" role="alert">
      <span>{{ loadError }}</span><button class="banner-retry" @click="load">↻ 重试</button>
    </div>

    <div class="panel" :class="{ 'panel--loading': loadState === 'loading' }">
      <div class="panel-head"><span>已注册的 Docker 连接</span><span v-if="loadState === 'idle'" class="panel-meta">{{ visibleConnections.length }} 个连接</span></div>
      <template v-if="loadState === 'loading'"><div v-for="i in 3" :key="i" class="skel-row"><div class="skel-bar" /></div></template>
      <div v-else-if="connections.length === 0" class="empty-row">还没有 Docker 连接，添加一个连接开始使用。</div>
      <ul v-else class="docker-list">
        <li v-for="connection in connections" :key="connection.id" class="docker-row">
            <div class="docker-main">
              <div class="docker-name">{{ connection.name }} <span v-if="connection.default" class="default-badge">默认</span><span v-if="!connection.enabled" class="disabled-badge">已停用</span></div>
              <div class="docker-addr mono">{{ connection.endpoint }}</div>
              <div v-if="testResults[connection.id]" class="test-result" :class="testResults[connection.id].ok ? 'test-result--ok' : 'test-result--fail'" role="status">
                <template v-if="testResults[connection.id].ok">✓ 连接正常<span v-if="testResults[connection.id].version"> · Docker {{ testResults[connection.id].version }}</span><span v-if="testResults[connection.id].platform"> · {{ testResults[connection.id].platform }}</span></template>
                <template v-else>✕ {{ testResults[connection.id].error }}</template>
              </div>
            </div>
            <div class="docker-actions">
              <button class="btn-ghost" :disabled="testingId === connection.id" @click="test(connection)">{{ testingId === connection.id ? '测试中…' : '测试连接' }}</button>
              <button class="btn-ghost" @click="openEdit(connection)">编辑</button>
              <button class="btn-ghost btn-danger" @click="openDelete(connection)">删除</button>
            </div>
          </li>
      </ul>
    </div>

    <Teleport to="body">
      <div v-if="modalOpen" class="modal-backdrop settings-dialog">
        <div class="modal" role="dialog" aria-modal="true" aria-labelledby="docker-modal-title">
          <h3 id="docker-modal-title" class="modal-title">{{ modalMode === 'add' ? '添加 Docker 连接' : '编辑 Docker 连接' }}</h3>
          <div v-if="formBanner" class="banner banner--error" role="alert">{{ formBanner }}</div>
          <form @submit.prevent="submit">
            <label class="field"><span class="field-label">名称</span><input v-model="form.name" class="field-input" placeholder="build-dind" autocomplete="off"><span v-if="formErrors.name" class="field-error">{{ formErrors.name }}</span></label>
            <label class="field"><span class="field-label">Docker daemon 地址</span><input v-model="form.endpoint" class="field-input mono" placeholder="tcp://build-dind:2375" autocomplete="off"><span class="field-help">例如 `unix:///var/run/docker.sock` 或 `tcp://build-dind:2375`。</span><span v-if="formErrors.endpoint" class="field-error">{{ formErrors.endpoint }}</span></label>
            <label class="check-field"><input v-model="form.default" type="checkbox"> <span>设为默认连接</span></label>
            <label class="check-field"><input v-model="form.enabled" type="checkbox"> <span>启用此连接</span></label>
            <div class="modal-actions"><button type="button" class="btn-ghost" :disabled="formSubmitting" @click="closeModal">取消</button><button type="submit" class="btn-primary" :disabled="formSubmitting">{{ formSubmitting ? '保存中…' : '保存' }}</button></div>
          </form>
        </div>
      </div>
      <div v-if="deleteModalOpen && deleting" class="modal-backdrop settings-dialog">
        <div class="modal" role="dialog" aria-modal="true" aria-labelledby="docker-delete-title">
          <h3 id="docker-delete-title" class="modal-title">删除 Docker 连接</h3>
          <div v-if="deleteBanner" class="banner banner--error" role="alert">{{ deleteBanner }}</div>
          <p class="modal-text">确定要删除 <strong>{{ deleting.name }}</strong> 吗？正在使用默认连接的构建任务可能会受到影响。</p>
          <div class="modal-actions"><button class="btn-ghost" :disabled="deleteSubmitting" @click="deleteModalOpen = false">取消</button><button class="btn-primary btn-danger" :disabled="deleteSubmitting" @click="confirmDelete">{{ deleteSubmitting ? '删除中…' : '确认删除' }}</button></div>
        </div>
      </div>
    </Teleport>
  </div>
</template>

<style scoped>
.docker-root { display: flex; flex-direction: column; gap: var(--settings-page-gap); }
.section-head { display: flex; justify-content: space-between; align-items: flex-start; gap: 24px; }
.section-title { font-size: var(--settings-title-size); font-weight: 600; color: var(--color-text); }
.section-desc { max-width: 64ch; margin-top: 6px; color: var(--color-faint); font-size: var(--settings-text-size); line-height: 1.55; }
.btn-primary, .btn-ghost { min-height: var(--settings-action-height); border-radius: var(--radius-sm); cursor: pointer; font-size: var(--settings-label-size); font-weight: 600; }
.btn-primary { display: inline-flex; align-items: center; gap: 6px; padding: 8px 14px; color: #fff; background: var(--color-primary); border: 0; white-space: nowrap; }
.btn-primary:disabled, .btn-ghost:disabled { opacity: .5; cursor: not-allowed; }
.btn-ghost { padding: 6px 12px; color: var(--color-dim); background: transparent; border: 1px solid var(--color-border); }
.btn-ghost:hover:not(:disabled) { color: var(--color-text); border-color: var(--color-dim); }
.btn-danger { color: var(--color-danger, #d4503e); }
.btn-primary.btn-danger { background: var(--color-danger, #d4503e); color: #fff; }
.banner { display: flex; gap: 8px; align-items: center; padding: 10px 14px; border-radius: var(--radius-md); font-size: var(--text-label); }
.banner--error { color: var(--color-danger, #d4503e); background: color-mix(in oklch, var(--color-danger, #d4503e) 10%, transparent); }
.banner-retry { margin-left: auto; color: inherit; background: none; border: 0; font-weight: 600; cursor: pointer; }
.panel { overflow: hidden; border: 1px solid var(--color-border); border-radius: var(--radius-lg); background: var(--color-surface); }
.panel--loading { opacity: .7; }.panel-head { display: flex; justify-content: space-between; padding: var(--settings-panel-header); border-bottom: 1px solid var(--color-border); color: var(--color-dim); font-size: var(--text-label); font-weight: 600; }.panel-meta { color: var(--color-faint); font-weight: 500; }
.skel-row { padding: 16px 18px; }.skel-bar { height: 16px; border-radius: 4px; background: linear-gradient(90deg, var(--color-border) 25%, transparent 50%, var(--color-border) 75%); background-size: 200% 100%; animation: skel 1.4s ease-in-out infinite; } @keyframes skel { to { background-position: -200% 0; } }
.empty-row { padding: var(--settings-empty-padding); color: var(--color-faint); text-align: center; font-size: var(--text-label); }
.docker-list { list-style: none; }.docker-row { display: flex; justify-content: space-between; align-items: flex-start; gap: 16px; padding: 16px 18px; border-bottom: 1px solid var(--color-border); flex-wrap: wrap; }.docker-row:last-child { border-bottom: 0; }.docker-main { min-width: 0; display: flex; flex-direction: column; gap: 5px; }.docker-name { color: var(--color-text); font-size: var(--text-body); font-weight: 600; }.docker-addr { color: var(--color-faint); font-size: var(--text-label); word-break: break-all; }.mono { font-family: var(--font-mono, ui-monospace, monospace); }.default-badge, .disabled-badge { display: inline-block; margin-left: 8px; padding: 2px 7px; border-radius: 999px; color: var(--color-primary); background: color-mix(in oklch, var(--color-primary) 12%, transparent); font-size: 11px; font-weight: 600; vertical-align: 2px; }.disabled-badge { color: var(--color-faint); background: var(--color-card-2); }.docker-actions { display: flex; gap: 8px; flex-wrap: wrap; justify-content: flex-end; }.test-result { margin-top: 4px; font-size: var(--settings-label-size); }.test-result--ok { color: var(--color-success, #2e8b57); }.test-result--fail { color: var(--color-danger, #d4503e); }
.modal-backdrop { position: fixed; inset: 0; z-index: 100; display: flex; align-items: center; justify-content: center; padding: 24px; background: color-mix(in oklch, var(--color-text) 40%, transparent); }.modal { width: 100%; max-width: 460px; display: flex; flex-direction: column; gap: 16px; padding: var(--settings-dialog-padding); border: 1px solid var(--color-border); border-radius: var(--radius-lg); background: var(--color-surface); box-shadow: var(--shadow-lg, 0 24px 60px rgba(0,0,0,.24)); }.modal-title { color: var(--color-text); font-size: var(--settings-dialog-title-size); font-weight: 600; }.modal-text { color: var(--color-dim); font-size: var(--settings-text-size); line-height: 1.5; }.field { display: flex; flex-direction: column; gap: 6px; margin-bottom: 14px; }.field-label { color: var(--color-dim); font-size: var(--settings-label-size); font-weight: 500; }.field-input { min-height: var(--settings-control-height); padding: 8px 12px; color: var(--color-text); background: var(--color-bg, var(--color-surface)); border: 1px solid var(--color-border); border-radius: var(--radius-sm); font-size: var(--settings-text-size); }.field-input:focus { outline: none; border-color: var(--color-primary); }.field-help { color: var(--color-faint); font-size: var(--settings-help-size); }.field-error { color: var(--color-danger, #d4503e); font-size: var(--settings-help-size); }.check-field { display: flex; align-items: center; gap: 8px; color: var(--color-dim); font-size: var(--settings-label-size); margin-bottom: 12px; }.modal-actions { display: flex; justify-content: flex-end; gap: 10px; margin-top: 4px; }
@media (max-width: 640px) { .section-head { flex-direction: column; }.btn-primary { width: 100%; justify-content: center; }.docker-actions { width: 100%; justify-content: flex-start; } }
</style>
