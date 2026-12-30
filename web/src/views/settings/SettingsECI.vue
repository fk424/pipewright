<script setup lang="ts">
import { onBeforeUnmount, ref, watch } from 'vue'
import { HttpError, type HttpOptions } from '../../api/http'
import { deleteECIConnection, getECINASStatus, listECIConnections, mountECINAS, saveECIConnection, unmountECINAS, type ECIConnection, type ECIConnectionInput, type ECINASMountStatus } from '../../api/eci'
import { usePermissionStore } from '../../stores/permissions'
import { useSessionStore } from '../../stores/session'
import { useEscapeKey } from '../../composables/useEscapeKey'
import { listCredentials, type Credential } from '../../api/credentials'

const permissions = usePermissionStore()
const session = useSessionStore()
let generation = 0
let request = new AbortController()
const state = ref<'idle' | 'loading' | 'error'>('idle')
const error = ref('')
const items = ref<ECIConnection[]>([])
const modal = ref(false)
const mode = ref<'add' | 'edit'>('add')
const form = ref<ECIConnectionInput>({ name: '', region: 'cn-hangzhou', credentialId: '', vpcId: '', vswitchId: '', securityGroupId: '', nasFileSystemId: '', nasMountTargetDomain: '', nasRootPath: '/', nasMountPath: '/mnt/nas' })
const credentials = ref<Credential[]>([])
const formError = ref('')
const saving = ref(false)
const deleting = ref<ECIConnection | null>(null)
const deletingBusy = ref(false)
const deleteError = ref('')
const mountItem = ref<ECIConnection | null>(null)
const copied = ref(false)
const nasStatus = ref<Record<string, ECINASMountStatus>>({})
const nasBusy = ref<Record<string, boolean>>({})

function options(): HttpOptions { return { signal: request.signal, headers: session.user?.multiTenant ? { 'X-Pipewright-Team': permissions.activeTeam } : undefined, throwOnUnauthorized: true } }
function message(e: unknown, fallback: string): string { return e instanceof HttpError ? e.apiError?.message ?? fallback : fallback }
async function load(): Promise<void> {
  const current = generation; state.value = 'loading'; error.value = ''
  try {
    const next = await listECIConnections(options())
    if (current !== generation) return
    items.value = next
    const statuses = await Promise.all(next.filter(hasNAS).map(async item => [item.id, await getECINASStatus(item.id, options())] as const))
    if (current === generation) nasStatus.value = Object.fromEntries(statuses)
    if (current === generation) state.value = 'idle'
  }
  catch (e) { if (current !== generation) return; items.value = []; error.value = message(e, '读取阿里云 ECI 配置失败，请稍后重试。'); state.value = 'error' }
}
function reset(): void { form.value = { name: '', region: 'cn-hangzhou', credentialId: '', vpcId: '', vswitchId: '', securityGroupId: '', nasFileSystemId: '', nasMountTargetDomain: '', nasRootPath: '/', nasMountPath: '/mnt/nas' }; formError.value = '' }
function add(): void { mode.value = 'add'; reset(); modal.value = true }
function edit(item: ECIConnection): void { mode.value = 'edit'; form.value = { ...item }; formError.value = ''; modal.value = true }
function close(): void { if (!saving.value) modal.value = false }
async function save(): Promise<void> {
  formError.value = ''
  if (!form.value.name.trim() || !form.value.region.trim() || !form.value.credentialId || !form.value.vpcId.trim() || !form.value.vswitchId.trim() || !form.value.securityGroupId.trim()) { formError.value = '名称、地域、凭证、VPC、VSwitch 和 Security Group 都不能为空。'; return }
  saving.value = true
  try { await saveECIConnection({ ...form.value, name: form.value.name.trim(), region: form.value.region.trim(), vpcId: form.value.vpcId.trim(), vswitchId: form.value.vswitchId.trim(), securityGroupId: form.value.securityGroupId.trim() }, options()); modal.value = false; await load() }
  catch (e) { formError.value = message(e, '保存阿里云 ECI 配置失败。') }
  finally { saving.value = false }
}
function askDelete(item: ECIConnection): void { deleting.value = item; deleteError.value = '' }
function hasNAS(item: ECIConnection): boolean { return !!item.nasFileSystemId && !!item.nasMountTargetDomain && !!item.nasRootPath }
function shellQuote(value: string): string { return `'${value.replaceAll("'", "'\\''")}'` }
function mountCommand(item: ECIConnection): string {
  const remote = `${item.nasMountTargetDomain}:${item.nasRootPath || '/'}`
  const target = `/mnt/pipewright-nas/${item.id}`
  return `mkdir -p ${shellQuote(target)} && mount -t nfs -o vers=4.0,noresvport ${shellQuote(remote)} ${shellQuote(target)}`
}
function showMount(item: ECIConnection): void { mountItem.value = item; copied.value = false }
async function toggleNAS(item: ECIConnection): Promise<void> {
  if (nasBusy.value[item.id]) return
  nasBusy.value = { ...nasBusy.value, [item.id]: true }
  try {
    const status = nasStatus.value[item.id]?.mounted
      ? await unmountECINAS(item.id, options())
      : await mountECINAS(item.id, options())
    nasStatus.value = { ...nasStatus.value, [item.id]: status }
  } catch (e) {
    error.value = message(e, 'NAS 挂载操作失败，请确认容器已配置 SYS_ADMIN 且网络可访问 NAS。')
    state.value = 'error'
  } finally {
    const next = { ...nasBusy.value }
    delete next[item.id]
    nasBusy.value = next
  }
}
async function copyMountCommand(): Promise<void> {
  if (!mountItem.value) return
  await navigator.clipboard.writeText(mountCommand(mountItem.value))
  copied.value = true
}
async function confirmDelete(): Promise<void> {
  if (!deleting.value || deletingBusy.value) return
  deletingBusy.value = true
  try { await deleteECIConnection(deleting.value.id, deleting.value.revision, options()); deleting.value = null; await load() }
  catch (e) { deleteError.value = message(e, '删除失败，配置可能已被其他人修改。') }
  finally { deletingBusy.value = false }
}
useEscapeKey(() => { if (modal.value) close(); else if (deleting.value && !deletingBusy.value) deleting.value = null })
  watch(() => [session.user?.userId, session.user?.multiTenant, permissions.activeTeam], () => { request.abort(); request = new AbortController(); generation++; modal.value = false; deleting.value = null; mountItem.value = null; if (session.user && (!session.user.multiTenant || permissions.activeTeam)) { void load(); void listCredentials(options()).then(v => { credentials.value = v }) } }, { immediate: true, flush: 'sync' })
onBeforeUnmount(() => { generation++; request.abort() })
</script>

<template>
  <div class="eci-root settings-page">
    <div class="section-head"><div><h2 class="section-title">阿里云 ECI</h2><p class="section-desc">配置阿里云弹性容器实例资源，并管理容器内的 NAS 挂载。</p></div><button class="btn-primary" :disabled="state === 'loading'" @click="add">＋ 添加 ECI 配置</button></div>
    <div v-if="state === 'error'" class="banner banner--error" role="alert"><span>{{ error }}</span><button class="banner-retry" @click="load">↻ 重试</button></div>
    <div class="panel" :class="{ 'panel--loading': state === 'loading' }"><div class="panel-head"><span>已配置的阿里云 ECI</span><span v-if="state === 'idle'" class="panel-meta">{{ items.length }} 个配置</span></div>
      <template v-if="state === 'loading'"><div v-for="i in 3" :key="i" class="skel-row"><div class="skel-bar" /></div></template>
      <div v-else-if="items.length === 0" class="empty-row">还没有阿里云 ECI 配置，添加一个配置开始使用。</div>
      <ul v-else class="eci-list"><li v-for="item in items" :key="item.id" class="eci-row"><div class="eci-main"><div class="eci-name">{{ item.name }} <span v-if="nasStatus[item.id]?.mounted" class="badge">NAS 已挂载</span></div><div class="eci-meta mono">{{ item.region }} · {{ item.vswitchId }} · {{ item.securityGroupId }}</div><div v-if="nasStatus[item.id]?.mounted" class="eci-meta mono">{{ nasStatus[item.id].path }}</div></div><div class="actions"><template v-if="hasNAS(item)"><button class="btn-ghost" :disabled="nasBusy[item.id]" @click="toggleNAS(item)">{{ nasBusy[item.id] ? '处理中…' : (nasStatus[item.id]?.mounted ? '取消挂载' : '挂载 NAS') }}</button><button class="btn-ghost" @click="showMount(item)">命令</button></template><button class="btn-ghost" @click="edit(item)">编辑</button><button class="btn-ghost btn-danger" @click="askDelete(item)">删除</button></div></li></ul>
    </div>
    <Teleport to="body">
      <div v-if="modal" class="modal-backdrop settings-dialog" @click.self="close">
        <div class="modal" role="dialog" aria-modal="true" aria-labelledby="eci-modal-title">
          <h3 id="eci-modal-title" class="modal-title">{{ mode === 'add' ? '添加阿里云 ECI 配置' : '编辑阿里云 ECI 配置' }}</h3>
          <div v-if="formError" class="banner banner--error" role="alert">{{ formError }}</div>
          <form class="eci-form" @submit.prevent="save">
            <label class="field"><span class="field-label">名称</span><input v-model="form.name" class="field-input" placeholder="aliyun-prod" autocomplete="off"></label>
            <label class="field"><span class="field-label">地域</span><input v-model="form.region" class="field-input mono" placeholder="cn-hangzhou" autocomplete="off"><span class="field-help">例如 `cn-hangzhou`、`cn-shanghai`。</span></label>
            <label class="field"><span class="field-label">阿里云凭证</span><select v-model="form.credentialId" class="field-input"><option value="">请选择阿里云凭证</option><option v-for="credential in credentials.filter(c => c.type === 'cloud' && c.provider === 'aliyun')" :key="credential.id" :value="credential.id">{{ credential.name }}（阿里云）</option></select><span class="field-help">请先在凭据保险库创建“云服务商 / 阿里云”凭据。</span></label>
            <label class="field"><span class="field-label">VPC ID</span><input v-model="form.vpcId" class="field-input mono" placeholder="vpc-xxxxxxxx" autocomplete="off"></label>
            <label class="field"><span class="field-label">VSwitch ID</span><input v-model="form.vswitchId" class="field-input mono" placeholder="vsw-xxxxxxxx" autocomplete="off"><span class="field-help">VSwitch 应属于上面填写的 VPC。</span></label>
            <fieldset class="nas-fieldset"><legend>NAS 共享存储配置</legend><p class="field-help nas-help">项目选择 NAS 时使用这里的统一配置；选择 EmptyDir 时以下字段不会生效。</p><label class="field"><span class="field-label">文件系统 ID</span><input v-model="form.nasFileSystemId" class="field-input mono" placeholder="系列 fs-xxxxxxxx" autocomplete="off"></label><label class="field"><span class="field-label">挂载点域名</span><input v-model="form.nasMountTargetDomain" class="field-input mono" placeholder="nas-xxxxxxxx.cn-hangzhou.nas.aliyuncs.com" autocomplete="off"></label><label class="field"><span class="field-label">远端路径</span><input v-model="form.nasRootPath" class="field-input mono" placeholder="/" autocomplete="off"></label><label class="field"><span class="field-label">容器内挂载路径</span><input v-model="form.nasMountPath" class="field-input mono" placeholder="/mnt/nas" autocomplete="off"></label></fieldset>
            <div class="modal-actions"><button type="button" class="btn-ghost" :disabled="saving" @click="close">取消</button><button type="submit" class="btn-primary" :disabled="saving">{{ saving ? '保存中…' : '保存' }}</button></div>
          </form>
        </div>
      </div>
      <div v-if="deleting" class="modal-backdrop settings-dialog" @click.self="deleting = null">
        <div class="modal" role="dialog" aria-modal="true" aria-labelledby="eci-delete-title">
          <h3 id="eci-delete-title" class="modal-title">删除阿里云 ECI 配置</h3>
          <div v-if="deleteError" class="banner banner--error" role="alert">{{ deleteError }}</div>
          <p class="modal-text">确定要删除 <strong>{{ deleting.name }}</strong> 吗？</p>
          <div class="modal-actions"><button class="btn-ghost" :disabled="deletingBusy" @click="deleting = null">取消</button><button class="btn-primary btn-danger" :disabled="deletingBusy" @click="confirmDelete">{{ deletingBusy ? '删除中…' : '确认删除' }}</button></div>
        </div>
      </div>
      <div v-if="mountItem" class="modal-backdrop settings-dialog" @click.self="mountItem = null">
        <div class="modal mount-modal" role="dialog" aria-modal="true" aria-labelledby="eci-mount-title">
          <h3 id="eci-mount-title" class="modal-title">NAS 挂载命令</h3>
          <p class="modal-text">这是 Linux 主机上的 NFS 挂载命令，仅用于查看和验证 NAS 配置，不会创建或修改 ECI 实例。</p>
          <pre class="mount-command"><code>{{ mountCommand(mountItem) }}</code></pre>
          <div class="mount-details"><span>文件系统：{{ mountItem.nasFileSystemId || '未填写' }}</span><span>远端路径：{{ mountItem.nasRootPath || '/' }}</span><span>容器内路径：/mnt/pipewright-nas/{{ mountItem.id }}</span></div>
          <div class="modal-actions"><button class="btn-ghost" @click="mountItem = null">关闭</button><button class="btn-primary" @click="copyMountCommand">{{ copied ? '已复制' : '复制命令' }}</button></div>
        </div>
      </div>
    </Teleport>
  </div>
</template>

<style scoped>
.eci-root { display: flex; flex-direction: column; gap: var(--settings-page-gap); }
.section-head { display: flex; justify-content: space-between; align-items: flex-start; gap: 24px; }
.section-title { font-size: var(--settings-title-size); font-weight: 600; color: var(--color-text); }
.section-desc { max-width: 64ch; margin-top: 6px; color: var(--color-faint); font-size: var(--settings-text-size); line-height: 1.55; }
.btn-primary, .btn-ghost { min-height: var(--settings-action-height); border-radius: var(--radius-sm); cursor: pointer; font-size: var(--settings-label-size); font-weight: 600; }
.btn-primary { display: inline-flex; align-items: center; justify-content: center; padding: 8px 14px; color: #fff; background: var(--color-primary); border: 0; white-space: nowrap; }
.btn-primary:disabled, .btn-ghost:disabled { opacity: .5; cursor: not-allowed; }
.btn-ghost { padding: 6px 12px; color: var(--color-dim); background: transparent; border: 1px solid var(--color-border); }
.btn-danger { color: var(--color-danger, #d4503e); }
.btn-primary.btn-danger { color: #fff; background: var(--color-danger, #d4503e); }
.banner { display: flex; align-items: center; gap: 8px; padding: 10px 14px; border-radius: var(--radius-md); font-size: var(--text-label); }
.banner--error { color: var(--color-danger, #d4503e); background: color-mix(in oklch, var(--color-danger, #d4503e) 10%, transparent); }
.banner-retry { margin-left: auto; color: inherit; background: none; border: 0; font-weight: 600; cursor: pointer; }
.panel { overflow: hidden; border: 1px solid var(--color-border); border-radius: var(--radius-lg); background: var(--color-surface); }
.panel--loading { opacity: .7; }
.panel-head { display: flex; justify-content: space-between; padding: var(--settings-panel-header); border-bottom: 1px solid var(--color-border); color: var(--color-dim); font-size: var(--text-label); font-weight: 600; }
.panel-meta { color: var(--color-faint); font-weight: 500; }
.skel-row { padding: 16px 18px; }.skel-bar { height: 16px; border-radius: 4px; background: var(--color-border); opacity: .7; }
.empty-row { padding: var(--settings-empty-padding); color: var(--color-faint); text-align: center; font-size: var(--text-label); }
.eci-list { list-style: none; }.eci-row { display: flex; justify-content: space-between; gap: 16px; padding: 16px 18px; border-bottom: 1px solid var(--color-border); flex-wrap: wrap; }.eci-row:last-child { border-bottom: 0; }
.eci-name { color: var(--color-text); font-size: var(--text-body); font-weight: 600; }.eci-meta { margin-top: 5px; color: var(--color-faint); font-size: var(--text-label); }.mono { font-family: var(--font-mono, ui-monospace, monospace); }
.badge { margin-left: 8px; padding: 2px 7px; border-radius: 999px; color: var(--color-primary); background: color-mix(in oklch, var(--color-primary) 12%, transparent); font-size: 11px; }.badge.muted { color: var(--color-faint); background: var(--color-card-2); }.actions { display: flex; gap: 8px; }
.modal-backdrop { position: fixed; inset: 0; z-index: 100; display: flex; align-items: center; justify-content: center; padding: 24px; background: color-mix(in oklch, var(--color-text) 40%, transparent); }
.modal { width: 100%; max-width: 460px; padding: var(--settings-dialog-padding); border: 1px solid var(--color-border); border-radius: var(--radius-lg); background: var(--color-surface); box-shadow: var(--shadow-lg, 0 24px 60px rgba(0, 0, 0, .24)); }
.modal-title { margin: 0 0 16px; color: var(--color-text); font-size: var(--settings-dialog-title-size); font-weight: 600; }.modal-text { color: var(--color-dim); font-size: var(--settings-text-size); line-height: 1.5; }
.eci-form { display: flex; flex-direction: column; gap: 0; }.field { display: flex; flex-direction: column; gap: 6px; margin-bottom: 14px; }.field-label { color: var(--color-dim); font-size: var(--settings-label-size); font-weight: 500; }.field-input { width: 100%; min-height: var(--settings-control-height); padding: 8px 12px; color: var(--color-text); background: var(--color-bg, var(--color-surface)); border: 1px solid var(--color-border); border-radius: var(--radius-sm); font-size: var(--settings-text-size); box-sizing: border-box; }.field-input:focus { outline: none; border-color: var(--color-primary); }.field-help { color: var(--color-faint); font-size: var(--settings-help-size); line-height: 1.4; }.check-field { display: flex; align-items: center; gap: 8px; margin: 0 0 12px; color: var(--color-dim); font-size: var(--settings-label-size); }.modal-actions { display: flex; justify-content: flex-end; gap: 10px; margin-top: 6px; }
.nas-fieldset { margin: 2px 0 6px; padding: 14px; border: 1px solid var(--color-border); border-radius: var(--radius-md); }.nas-fieldset legend { padding: 0 6px; color: var(--color-dim); font-size: var(--settings-label-size); font-weight: 600; }.nas-help { margin: -2px 0 14px; }
.mount-modal { max-width: 620px; }.mount-command { overflow-x: auto; margin: 14px 0; padding: 14px; border: 1px solid var(--color-border); border-radius: var(--radius-sm); color: var(--color-text); background: var(--color-bg, var(--color-surface)); font: 12px/1.6 var(--font-mono, ui-monospace, monospace); white-space: pre-wrap; overflow-wrap: anywhere; }.mount-details { display: flex; flex-direction: column; gap: 5px; color: var(--color-faint); font-size: var(--settings-help-size); font-family: var(--font-mono, ui-monospace, monospace); }
@media (max-width: 640px) { .section-head { flex-direction: column; }.section-head > .btn-primary { width: 100%; }.actions { width: 100%; }.actions .btn-ghost { flex: 1; } .modal-backdrop { align-items: flex-end; padding: 12px; }.modal { max-width: none; max-height: calc(100dvh - 24px); overflow-y: auto; padding: 18px; } }
</style>
