<script setup>
import { computed, ref, watch, onMounted, onUnmounted, nextTick } from 'vue'
import { formats, formatError, formatLabel, formatValue, validateFields } from './fields.js'

import ApplicationInstances from './ApplicationInstances.vue'
import SiteFailover from './SiteFailover.vue'
import ReleaseHistory from './ReleaseHistory.vue'
import FieldDiff from './FieldDiff.vue'
import CodeEditor from './CodeEditor.vue'
import { compareFields, labels } from './diff.js'

const baseline = ref([]), comparison = ref(null), remote = ref(null)
const left = ref(0), right = ref(0), historyRevision = ref(0)
const changes = computed(() => compareFields(baseline.value, fields.value))
const fieldStates = computed(() => new Map(changes.value.map(item => [item.key, item.type])))
const latestVersion = computed(() => Number(remote.value?.LATEST ?? selected.value?.LATEST ?? 0))
// 行编辑先写入独立副本，取消时保留列表和发布快照。
const editingField = ref(null), fieldError = ref(''), fieldMessage = ref(''), stableFields = ref([])
const fieldFormatError = computed(() => editingField.value ? formatError(editingField.value) : '')
const addingField = ref(false), fieldEditor = ref(null), addButton = ref(null)
const editRows = ref([]), chosenIds = ref([]), savingField = ref(false)
const selectedChanges = computed(() => changes.value.filter(c => editRows.value.some(e => e.key === c.key && chosenIds.value.includes(e.id))))
async function beginField(field) {
  if (!dataSetId.value.trim()) { error.value = '请先填写配置集名称'; return }
  addingField.value = !field
  editingField.value = field ? {...field} : makeField()
  fieldError.value = ''
  fieldMessage.value = ''
  await nextTick()
  fieldEditor.value.showModal()
  fieldEditor.value.querySelector(addingField.value ? 'input' : 'textarea').focus()
}
function closeField() {
  if (savingField.value) return
  fieldEditor.value.close()
  editingField.value = null
  fieldError.value = ''
  fieldMessage.value = ''
}
/** 用户重新输入或切换格式时清除上一轮校验提示。 */
function clearFieldStatus() {
  fieldError.value = ''
  fieldMessage.value = ''
}
/** 显式校验当前值，成功时给出提示，失败时沿用保存校验的错误文案。 */
function validateEditingField() {
  const error = formatError(editingField.value)
  fieldError.value = error
  fieldMessage.value = error ? '' : '格式校验通过'
}
/** 只在当前格式可格式化时转换文本；解析失败保留原值并显示错误。 */
function formatEditingField() {
  if (!editingField.value || editingField.value.format === 'STRING') return
  try {
    editingField.value.value = formatValue(editingField.value)
    fieldError.value = ''
    fieldMessage.value = formatLabel(editingField.value.format) + ' 已格式化'
  } catch (e) {
    fieldError.value = e.message
    fieldMessage.value = ''
  }
}
async function persistField(key, after) {
  const previous = editRows.value.find(e => e.key===key)
  const selectedKeys = new Set(editRows.value.filter(e => chosenIds.value.includes(e.id)).map(e => e.key))
  await request('data-sets/'+encodeURIComponent(dataSetId.value)+'/edits',{
    key, after, previousId:previous?.id, revision:revision.value
  })
  await refresh(dataSetId.value)
  chosenIds.value = editRows.value.filter(e => selectedKeys.has(e.key)).map(e => e.id)
}
async function saveField() {
  if (savingField.value) return
  const field = editingField.value
  fieldMessage.value = ''
  savingField.value = true
  try {
    const [after] = validateFields([field])
    if (fields.value.some(f => f.id !== field.id && f.key === field.key)) throw Error('配置键已存在')
    await persistField(field.key,after)
    notice.value = '已保存编辑快照'
  } catch (e) { fieldError.value = e.message }
  finally { savingField.value = false }
}
// 待审批的发布命令保存完整快照，只标记相对提交基线有差异的键。
const pendingChanges = computed(() => {
  const pending = new Map()
  for (const draft of waiting.value.filter(d => d.submittedByMe && d.dataSetId === dataSetId.value)) {
    const command = JSON.parse(draft.command)
    if (command.action !== 'publish' || !Array.isArray(command.fields) || command.expectedRevision !== revision.value) continue
    for (const change of compareFields(baseline.value,command.fields)) pending.set(change.key,change)
  }
  return pending
})
const listRows = computed(() => {
  const published = new Map(baseline.value.map(f => [f.key,f]))
  const current = new Map(fields.value.map(f => [f.key,f]))
  const gray = new Map(compareFields(stableFields.value,baseline.value).map(c => [c.key,c]))
  const keys = new Set([...current.keys(),...published.keys(),...pendingChanges.value.keys(),...gray.keys()])
  return [...keys].map(key => {
    const local = fieldStates.value.get(key), pending = pendingChanges.value.get(key)
    const rollout = gray.get(key)
    const field = current.get(key) || published.get(key) || pending?.current || rollout?.previous
    const change = local || pending?.type || rollout?.type
    return { key, field, current:current.get(key), original:published.get(key), change,
      editId:editRows.value.find(e => e.key===key)?.id,
      status:pending && (!local || waiting.value.some(d => d.dataSetId===dataSetId.value && JSON.parse(d.command).editIds?.includes(editRows.value.find(e=>e.key===key)?.id) && JSON.parse(d.command).expectedRevision===revision.value)) ? '待审批' : local ? '未发布' : pending ? '待审批' : selected.value?.DURABILITY==='PENDING' ? '待异地确认' : rollout ? (selected.value?.PAUSED ? '灰度已暂停' : '灰度中') : '已发布' }
  })
})
const keySearch = ref(''), statusFilter = ref('')
const filteredRows = computed(() => listRows.value.filter(row =>
  row.key.toLowerCase().includes(keySearch.value.trim().toLowerCase()) &&
  (!statusFilter.value || row.status === statusFilter.value)))
const selectable = computed(() => filteredRows.value.filter(r => r.editId && r.status==='未发布').map(r => r.editId))
const allChecked = computed(() => selectable.value.length>0 && selectable.value.every(id => chosenIds.value.includes(id)))
function toggleVisible() {
  chosenIds.value = allChecked.value ? chosenIds.value.filter(id => !selectable.value.includes(id))
    : [...new Set([...chosenIds.value,...selectable.value])]
}
const diffDialog = ref(null), rowDiff = ref(null), releaseDialog = ref(null), reviewMode = ref(false)
function showDiff(key) {
  rowDiff.value = changes.value.find(c => c.key===key)
  diffDialog.value.showModal()
}
function openRelease(review) {
  reviewMode.value = review
  error.value = ''
  releaseDialog.value.showModal()
}
function openRevoke() {
  if (!selected.value || selected.value.REVOKED) return
  action.value = 'revoke'
  openRelease(false)
}
async function confirmRelease(event) {
  if (!releaseDialog.value?.open || !releaseDialog.value.contains(event.submitter)) return
  const dialog = releaseDialog.value
  await run(async () => {
    await submit(reviewMode.value)
    dialog.close()
  })
}

const ssoEnabled = ref(false), enterprise = ref(false)
let timer, checking = false
onMounted(async () => {
  timer = setInterval(checkRevision, 15000)
  try {
    const response = await fetch('/console-auth/settings')
    if (response.ok) ssoEnabled.value = (await response.json()).enabled
    if (ssoEnabled.value && new URLSearchParams(location.search).get('sso') === '1') {
      window.history.replaceState(null, '', location.pathname)
      await run(() => login(true))
    }
  } catch { /* 管理令牌登录可独立使用。 */ }
})
onUnmounted(() => clearInterval(timer))
async function checkRevision() {
  const row = selected.value
  if (!connected.value || !row || busy.value || checking || document.hidden) return
  checking = true
  try {
    const latest = (await request('data-sets')).find(r => r.dataSetId === row.dataSetId)
    if (selected.value === row && latest?.REVISION > row.REVISION) remote.value = latest
  } catch { /* 后台检查失败时保留当前编辑内容，下一轮重试。 */ }
  finally { checking = false }
}
function canReplace() {
  return !editingField.value || window.confirm('放弃弹窗中尚未保存的内容？')
}
async function snapshot(version) {
  if (version === 0) return []
  return request('data-sets/' + encodeURIComponent(selected.value.dataSetId) + '/versions/' + version + '/fields')
}
async function compareVersions(a,b) {
  const [old,next] = await Promise.all([snapshot(a),snapshot(b)])
  comparison.value = { before: a ? 'v'+a : '空快照', after: 'v'+b, changes: compareFields(old,next) }
}
const tabs = ['配置列表', '发布记录', '审批单', '实例列表', '机房切换']
const tab = ref(tabs[0]), token = ref(''), connected = ref(false), busy = ref(false)
const dataSets = ref([]), drafts = ref([])
const selected = ref(null), fields = ref([]), dataSetId = ref(''), filter = ref('')
const grants = ref([]), workspace = ref('')
watch([workspace, () => selected.value?.dataSetId], () => { keySearch.value=''; statusFilter.value='' })
const workspaceOptions = computed(() => {
  const apps = [...new Set(grants.value.map(scope => scope.slice(0, scope.lastIndexOf('/'))))]
  return apps.flatMap(app => {
    const standard = ['dev','test','pre','product'].map(env => app+'/'+env)
    return [...new Set([...standard,...grants.value.filter(scope => scope.startsWith(app+'/'))])]
  })
})
const application = computed(() => workspace.value.split('/').slice(0,2).join('/'))
const applications = computed(() => [...new Set(grants.value.map(scope => scope.split('/').slice(0,2).join('/')))])
function applicationLabel(app) {
  const label = app.split('/')[1]
  return applications.value.filter(a => a.split('/')[1]===label).length>1 ? app : label
}
function scopeForApplication(app, currentScope) {
  const options=grants.value.filter(scope => scope.startsWith(app+'/'))
  const env=currentScope.split('/')[2]
  return options.find(s => s.split('/')[2]===env) || options[0]
}
function switchApplication(event) {
  const next=scopeForApplication(event.target.value, workspace.value)
  event.target.value=application.value
  switchWorkspace(next)
}
const grayMode = ref('all'), selectedIps = ref([]), onlineIps = ref([]), currentIps = ref([])
const ipLoading = ref(false), ipError = ref('')
const action = ref('publish'), reason = ref(''), percentage = ref(100), source = ref(null)
let ipGeneration = 0
async function loadOnlineIps() {
  const id = ++ipGeneration
  ipError.value = ''; ipLoading.value = true
  try {
    const ips = await request('data-sets/'+encodeURIComponent(selected.value.dataSetId)+'/online-ips')
    if (id !== ipGeneration) return
    onlineIps.value = ips
    selectedIps.value = selectedIps.value.filter(ip => ips.includes(ip))
  } catch (e) {
    if (id !== ipGeneration) return
    ipError.value = e.message; onlineIps.value = []; selectedIps.value = []
  } finally {
    if (id === ipGeneration) ipLoading.value = false
  }
}
watch([grayMode,selected,action], () => {
  ++ipGeneration
  onlineIps.value = []; selectedIps.value = []; ipError.value = ''; ipLoading.value = false
  if (grayMode.value === 'ip' && selected.value) loadOnlineIps()
})
const needsIp = computed(() => ['publish','expand'].includes(action.value) && grayMode.value === 'ip' && (ipLoading.value || !selectedIps.value.length))

const error = ref(''), notice = ref('')
const actions = { publish: '发布', expand: '扩量', pause: '暂停', resume: '恢复', rollbackKeys: '按配置项回滚', revoke: '撤销配置集', restore: '恢复发布' }
// 已撤销配置集可以通过历史版本恢复，或编辑后重新发布；撤销操作本身不可重复执行。
const actionOptions = computed(() => {
  if (!selected.value?.REVOKED) {
    const { restore, ...normal } = actions
    return normal
  }
  const options = { publish: actions.publish }
  if (Number(selected.value.LATEST) > 0) options.restore = actions.restore
  return options
})
const visible = computed(() => dataSets.value.filter(s => s.dataSetId.includes(filter.value)))
const waiting = computed(() => drafts.value.filter(d => d.state === 'SUBMITTED'))
const createDialog=ref(null), newDataSetId=ref(''), createError=ref(''), creating=ref(false)
const createScope=ref('')
const createApplication=computed(() => createScope.value.split('/').slice(0,2).join('/'))
function openCreateDataSet() {
  createScope.value=workspace.value
  newDataSetId.value=''
  createError.value=''
  createDialog.value.showModal()
}
async function createDataSet() {
  if (creating.value) return
  const target=createScope.value
  if (!grants.value.includes(target)) {
    createError.value='请选择已授权的应用和环境'
    return
  }
  const requested=newDataSetId.value.trim()
  if (!/^[A-Za-z0-9_.-]{1,128}$/.test(requested)) {
    createError.value='请输入 1 至 128 位字母、数字、下划线、点或短横线'
    return
  }
  creating.value=true
  try {
    await request('data-sets',{dataSetId:requested},target)
  } catch(e) {
    createError.value=e.message
    return
  } finally {
    creating.value=false
  }
  createDialog.value.close()
  filter.value=''
  tab.value=tabs[0]
  await run(async () => {
    const original=workspace.value
    workspace.value=target
    try { await refresh(requested) }
    catch(e) {
      workspace.value=original
      throw Error('配置集已创建，加载目标工作空间失败：'+e.message)
    }
  })
}
const revision = computed(() => selected.value?.REVISION ?? 0)
async function request(path, body, scope=workspace.value) {
  const response = await fetch('/api/' + path, {
    headers: { ...(scope ? {'X-Kaer-Scope':scope} : {}), ...(enterprise.value ? { 'X-Kaer-Console': 'sso' } : { Authorization: 'Bearer ' + token.value }), 'Content-Type': 'application/json' },
    method: body ? 'POST' : 'GET', body: body ? JSON.stringify(body) : undefined
  })
  const data = await response.json().catch(() => ({}))
  if (!response.ok) throw Error(data.message || '请求失败（HTTP ' + response.status + '）')
  return data
}
async function run(task) {
  if (busy.value) return
  busy.value = true; error.value = ''; notice.value = ''
  try { await task() } catch (e) { error.value = e.message } finally { busy.value = false }
}
function makeField(field = { key: '', format: 'STRING', value: '' }) {
  return { ...field, id: crypto.randomUUID() }
}
function edit(row, items) {
  editRows.value=[]; chosenIds.value=[]
  const revoked = !!row?.REVOKED
  editingField.value = null; stableFields.value = revoked ? [] : items
  // 已撤销配置集当前生效内容为空，历史快照只作为恢复草稿，避免误显示为已发布。
  baseline.value = revoked ? [] : items.filter(f => f.key).map(f => ({...f})); comparison.value = null; remote.value = null
  selected.value = row; dataSetId.value = row?.dataSetId || ''; fields.value = items.map(makeField)
  action.value = revoked && Number(row?.LATEST) > 0 ? 'restore' : 'publish'
  historyRevision.value = Number(row?.REVISION || 0)
  right.value = latestVersion.value; left.value = Math.max(0, right.value - 1)
  grayMode.value='all'; selectedIps.value=[]; currentIps.value=[]
  percentage.value = 100; source.value = revoked && Number(row?.LATEST) > 0 ? Number(row.LATEST) : null; reason.value = ''
}
async function select(row) {
  if (!row) { edit(null, []); return }
  const path = 'data-sets/' + encodeURIComponent(row.dataSetId)
  const [items, edits] = await Promise.all([row.LATEST ? request(path + '/versions/' + row.LATEST + '/fields') : [], request(path + '/edits')])
  const ips = row.CANDIDATE && row.PERCENTAGE === 0 ? await request(path+'/gray-ips/'+row.CANDIDATE) : []
  const stable = row.REVOKED ? [] : row.CANDIDATE ? await request(path+'/versions/'+row.STABLE+'/fields') : items
  edit(row, items)
  editRows.value = edits
  const working = new Map(items.map(f => [f.key,f]))
  for (const e of edits) {
    if (e.afterJson == null) working.delete(e.key)
    else working.set(e.key,JSON.parse(e.afterJson))
  }
  fields.value = [...working.values()].map(makeField)
  stableFields.value = stable
  currentIps.value = ips
}
async function refresh(preferred) {
  const rows = await request('data-sets')
  const queue = await request('drafts').catch(e => {
    if (/read-only replica/.test(e.message)) return []
    throw e
  })
  await select(rows.find(s => s.dataSetId === preferred) || rows[0])
  dataSets.value = rows; drafts.value = queue
}
async function login(useSso = false) {
  enterprise.value = useSso
  const result = await request('data-sets/workspace')
  grants.value = result.scopes || [result.scope]
  workspace.value = result.scope
  await refresh(); connected.value = true
}
async function switchWorkspace(next) {
  if (next === workspace.value || !canReplace()) return
  await run(async () => {
    const previous = workspace.value
    workspace.value = next
    try { await refresh() } catch (e) { workspace.value = previous; throw e }
    filter.value = ''; tab.value = tabs[0]
  })
}
function disconnect() {
  workspace.value=''; grants.value=[]; connected.value = false; token.value = ''; dataSets.value = []; drafts.value = []; edit(null, [])
  filter.value = ''; tab.value = tabs[0]; notice.value = ''; error.value = ''
}
const rollbackDiff = ref(null), rollbackKeys = ref([])
watch([source, action, selected], () => {
  rollbackDiff.value = null
  rollbackKeys.value = []
}, {flush:'sync'})
async function previewRollback() {
  const version = source.value
  if (!Number.isInteger(version) || version < 1 || version >= selected.value.LATEST)
    throw Error('请选择早于当前版本的快照')
  const historical = await snapshot(version)
  rollbackDiff.value = compareFields(baseline.value,historical)
  rollbackKeys.value = []
}
async function submit(review) {
  if (editingField.value) return
  if (action.value === 'revoke' && selected.value?.REVOKED) throw Error('配置集已撤销')
  const encodedDataSetId = encodeURIComponent(dataSetId.value)
  const actionName = action.value === 'restore' ? 'rollback' : action.value
  const payload = { action: actionName, requestId: crypto.randomUUID(), reason: reason.value,
    expectedRevision: revision.value, percentage: ['publish','expand'].includes(action.value) && grayMode.value==='percent' ? percentage.value : 100, sourceVersion: source.value || 0 }
  if (action.value === 'restore' && (!Number.isInteger(source.value) || source.value < 1 || source.value > Number(selected.value?.LATEST || 0))) {
    throw Error('请选择有效的历史版本进行恢复')
  }
  if (['publish','expand'].includes(action.value) && grayMode.value==='ip') {
    if (!selectedIps.value.length) throw Error('请至少勾选一个在线 IP')
    payload.grayIps = selectedIps.value
  }
  if (action.value === 'rollbackKeys') {
    if (!rollbackDiff.value || !rollbackKeys.value.length) throw Error('请预览并勾选要回滚的配置项')
    payload.rollbackKeys = [...rollbackKeys.value]
  }
  if (action.value === 'publish') {
    if (!selectedChanges.value.length) throw Error('请勾选本次发布的配置')
    const next = new Map(baseline.value.map(f => [f.key,f]))
    for (const change of selectedChanges.value) {
      if (change.current) next.set(change.key,change.current)
      else next.delete(change.key)
    }
    payload.fields = validateFields([...next.values()])
    payload.editIds = [...chosenIds.value]
  }
  const result = await request(review ? 'drafts/' + encodedDataSetId : 'data-sets/' + encodedDataSetId + '/commands', payload)
  await refresh(dataSetId.value)
  if (review) tab.value = '审批单'
  notice.value = review ? '已提交审批' : result.DURABILITY==='PENDING' ? '本地已提交，等待灾备库确认' : '发布操作已完成'
}
async function approve(draft) {
  const result = await request('drafts/' + draft.id + '/approve', {})
  await refresh(draft.dataSetId); notice.value = result.DURABILITY==='PENDING' ? '审批通过，等待灾备库确认' : '已批准并执行'
}
</script>
<template>
<div class="layout">
  <header class="appbar"><div class="brand"><i aria-hidden="true">K</i><strong>Kaer</strong><span>配置中心</span></div>
    <nav class="guide-links" aria-label="帮助文档"><a href="/docs/capabilities.html" target="_blank" rel="noopener">核心能力</a><a href="/docs/integration.html" target="_blank" rel="noopener">接入文档</a></nav>
    <div v-if="connected" class="session"><span class="online-dot"></span>已连接<button type="button" :disabled="busy" @click="canReplace() && disconnect()">断开</button></div>
  </header>
  <main><div class="content" :class="{authenticated:connected}">
      <template v-if="!connected">
        <div class="login">
          <h1>连接配置工作台</h1>
          <p>使用管理凭据访问已授权的配置集。</p>
          <form @submit.prevent="run(() => login(false))"><label>管理凭据<input type="password" v-model.trim="token" required autocomplete="off" placeholder="粘贴管理令牌"></label><button class="primary" :disabled="busy">{{busy ? '连接中…' : '连接工作台 →'}}</button></form><a v-if="ssoEnabled" class="enterprise-login" href="/console-auth/login">企业 SSO 登录</a>
        </div>
      </template>
      <template v-else>
        <div v-if="remote" class="revision-alert" role="status">服务端已有新修订 r{{remote.REVISION}}（v{{remote.LATEST}}），当前编辑基于 r{{revision}}。
          <button :disabled="busy" @click="run(async () => { const newer=remote; await compareVersions(selected.LATEST,newer.LATEST); left=selected.LATEST; right=newer.LATEST; historyRevision=newer.REVISION; tab='发布记录' })">查看远端变化</button></div>
        <div class="work">
          <aside class="sidebar"><div class="workspace-picker scope-picker">
            <label>应用<select :value="application" :disabled="busy" @change="switchApplication"><option v-for="app in applications" :key="app" :value="app">{{applicationLabel(app)}}</option></select></label>
            <label>环境<select :value="workspace" :disabled="busy" @change="e=>{const next=e.target.value;e.target.value=workspace;switchWorkspace(next)}"><option v-for="scope in workspaceOptions.filter(s=>s.startsWith(application+'/'))" :key="scope" :value="scope" :disabled="!grants.includes(scope)">{{scope.split('/')[2]}}{{grants.includes(scope) ? '' : '（未授权）'}}</option></select></label>
          </div><section class="catalog"><div class="panel-title"><h2>配置集</h2><span>{{dataSets.length}}</span></div>
            <input v-model="filter" type="search" placeholder="搜索配置集" aria-label="搜索配置集">
            <button v-for="row in visible" :key="row.dataSetId" :class="{chosen:selected?.dataSetId===row.dataSetId, revoked:row.REVOKED}" :disabled="busy" @click="canReplace() && run(() => select(row))">{{row.dataSetId}}<span>{{row.REVOKED ? '已撤销' : 'v'+row.LATEST}}</span></button>
            <small v-if="!visible.length">没有匹配的配置集</small>
            <button class="create" :disabled="busy" @click="openCreateDataSet">＋ 新建配置集</button>
          </section></aside>
          <dialog ref="createDialog" class="field-dialog" aria-labelledby="create-set-title" @cancel="creating && $event.preventDefault()">
            <form class="field-edit" @submit.prevent="createDataSet">
              <h3 id="create-set-title">新建配置集</h3>
              <label>应用<select :value="createApplication" :disabled="creating" @change="createScope=scopeForApplication($event.target.value,createScope); createError=''">
                <option v-for="app in applications" :key="app" :value="app">{{applicationLabel(app)}}</option>
              </select></label>
              <label>环境<select v-model="createScope" :disabled="creating" required @change="createError=''">
                <option v-for="scope in workspaceOptions.filter(s=>s.startsWith(createApplication+'/'))" :key="scope" :value="scope" :disabled="!grants.includes(scope)">{{scope.split('/')[2]}}{{grants.includes(scope)?'':'（未授权）'}}</option>
              </select></label>
              <label>配置集名称<input v-model="newDataSetId" :disabled="creating" required maxlength="128" autofocus autocomplete="off" placeholder="例如 order"></label>
              <small v-if="createError" role="alert" class="bad">{{createError}}</small>
              <div><button type="button" :disabled="creating" @click="createDialog.close()">取消</button>
                <button type="submit" class="primary" :disabled="creating">{{creating?'创建中…':'创建'}}</button></div>
            </form>
          </dialog>
          <section class="panel">
            <div class="context-path">{{applicationLabel(application)}} <span>/</span> {{workspace.split('/')[2]}}</div>
            <div class="titlebar"><div><h1>{{['机房切换','审批单'].includes(tab) ? tab : (dataSetId || '配置集')}}</h1><span v-if="selected && !['机房切换','审批单'].includes(tab)" class="version">v{{selected.LATEST}} · 修订 {{revision}}<b v-if="selected.REVOKED" class="revoked-badge">已撤销</b></span></div><button v-if="!['配置列表','实例列表','机房切换'].includes(tab)" :disabled="busy" @click="canReplace() && run(() => refresh(selected?.dataSetId))">↻ 刷新</button></div>
            <div class="surface"><nav aria-label="配置工作区视图"><button v-for="item in tabs" :key="item" :class="{active:tab===item}" :disabled="!connected || busy" @click="tab=item">{{ item }}<small v-if="item==='审批单' && waiting.length">{{ waiting.length }}</small></button></nav>            <p v-if="tab==='配置列表' && !selected" class="empty">当前环境暂无配置集，请点击「新建配置集」。</p>
            <form v-else-if="tab==='配置列表'" @submit.prevent="confirmRelease">
              <fieldset :disabled="busy">
              <div class="config-tools">
                <select v-model="statusFilter" aria-label="发布状态筛选"><option value="">全部状态</option><option v-for="status in ['未发布','待审批','待异地确认','灰度中','灰度已暂停','已发布']" :key="status">{{status}}</option></select>
                <input type="search" v-model="keySearch" aria-label="搜索配置键" placeholder="搜索配置键" @keydown.enter.prevent>
                <button type="button" @click="run(() => refresh(selected?.dataSetId))">刷新</button>
                <div class="config-actions">
                  <button type="button" class="primary" ref="addButton" @click="beginField(null)">＋ 新增配置</button>
                  <button type="button" @click="openRelease(true)">提交审批</button>
                  <button type="button" class="publish-button" @click="openRelease(false)">去发布 <b v-if="chosenIds.length">{{chosenIds.length}}</b></button>
                  <button type="button" :disabled="latestVersion===0" @click="tab='发布记录'; run(() => compareVersions(left,right))">版本对比</button>
                  <button type="button" v-if="!selected.REVOKED" class="danger-button" @click="openRevoke">撤销配置集</button>
                </div>
              </div>
              <div class="editor-scroll"><table class="config-list"><thead><tr>
                <th><input type="checkbox" aria-label="选择当前筛选中的所有未发布项" :checked="allChecked" :disabled="!selectable.length" :indeterminate="!allChecked && selectable.some(id=>chosenIds.includes(id))" @change="toggleVisible"></th>
                <th>配置键</th><th>配置值</th><th>发布状态</th><th>操作</th></tr></thead>
                <tbody><tr v-for="row in filteredRows" :key="row.key" :class="['field',row.change]">
                  <td><input type="checkbox" v-model="chosenIds" :disabled="!row.editId || row.status!=='未发布'" :value="row.editId" :aria-label="'选择 '+row.key"></td>
                  <td><code>{{row.key}}</code> <span v-if="row.change" :class="['tag',row.change]">{{labels[row.change]}}</span></td>
                  <td><pre :title="row.field?.value">{{row.field?.value}}</pre><small v-if="row.field?.format!=='STRING'">{{row.field?.format}}</small></td>
                  <td><span :class="['tag',row.status==='已发布' ? 'added' : 'modified']">{{row.status}}</span></td>
                  <td><button type="button" v-if="row.editId" @click="run(() => persistField(row.key,row.original || null))">撤销</button>
                    <template v-if="row.current"><button type="button" @click="beginField(row.current)">修改</button>
                    <button type="button" @click="run(() => persistField(row.key,null))">删除</button></template>
                    <button v-if="fieldStates.has(row.key)" type="button" @click="showDiff(row.key)">对比</button>
                  </td></tr></tbody></table>
                <p v-if="!filteredRows.length" class="empty">{{listRows.length ? '没有匹配的配置项' : '暂无配置项'}}</p></div>
              <dialog ref="diffDialog" class="field-dialog review-dialog" aria-label="配置项对比">
                <FieldDiff v-if="rowDiff" :changes="[rowDiff]" before="已发布" after="当前编辑"/>
                <footer><button type="button" @click="diffDialog.close()">关闭</button></footer>
              </dialog>
                <dialog v-if="editingField" ref="fieldEditor" class="field-dialog field-editor-dialog" aria-labelledby="field-editor-heading" @cancel.prevent="closeField">
                  <div class="field-edit">
                    <div class="field-editor-head">
                      <div>
                        <h3 id="field-editor-heading">{{addingField ? '新增配置项' : '编辑配置项'}}</h3>
                        <small>{{addingField ? '填写配置键、选择格式并录入配置值。' : '修改后保存为待发布快照。'}}</small>
                      </div>
                      <button type="button" class="dialog-close" aria-label="关闭编辑弹窗" :disabled="savingField" @click="closeField">×</button>
                    </div>
                    <div class="field-editor-body">
                    <label>配置键<input v-model="editingField.key" :readonly="!addingField" @keydown.enter.prevent="saveField" @input="clearFieldStatus" aria-label="配置键"></label>
                    <div class="format-row">
                      <span class="field-caption">值格式</span>
                      <div class="format-options" role="radiogroup" aria-label="配置值格式">
                        <label v-for="format in formats" :key="format" class="format-choice" :class="{selected: editingField.format===format}">
                          <input type="radio" name="field-format" :value="format" v-model="editingField.format" @change="clearFieldStatus">
                          <span>{{formatLabel(format)}}</span>
                        </label>
                      </div>
                    </div>
                    <div class="value-field">
                      <div class="value-heading">
                        <label class="field-caption" for="field-value">配置值</label>
                        <div class="value-actions">
                          <button type="button" class="validate-button" :disabled="savingField" @click="validateEditingField">校验</button>
                          <button type="button" class="format-button" :disabled="savingField || editingField.format==='STRING'" :title="editingField.format==='STRING' ? '纯文本无需格式化' : '格式化 '+formatLabel(editingField.format)" @click="formatEditingField">格式化</button>
                        </div>
                      </div>
                      <CodeEditor id="field-value" v-model="editingField.value" :format="editingField.format" @input="clearFieldStatus" />
                      <div class="value-meta"><span>{{formatLabel(editingField.format)}}</span><span>{{editingField.value.length}} 字符</span></div>
                      <small v-if="fieldError || fieldFormatError" role="alert" class="bad">{{fieldError || fieldFormatError}}</small>
                      <small v-else-if="fieldMessage" role="status" class="field-ok">{{fieldMessage}}</small>
                    </div>
                    </div>
                    <div class="field-actions"><button type="button" :disabled="savingField" @click="closeField">取消</button><button type="button" class="primary" :disabled="savingField" @click="saveField">{{savingField ? '保存中…' : '保存变更'}}</button></div>
                  </div>
                </dialog>
              <dialog ref="releaseDialog" class="field-dialog review-dialog" :aria-label="reviewMode ? '提交审批' : '发布确认'" @cancel="busy && $event.preventDefault()">
                <h2>{{reviewMode ? '提交审批' : '发布确认'}}</h2>
                <FieldDiff v-if="action==='publish' && selectedChanges.length" :changes="selectedChanges" before="已发布" after="本次发布"/>
                <p v-if="action==='publish' && !selectedChanges.length">请返回配置列表勾选待发布的变更。</p>
              <section class="release"><div class="release-head"><h3>发布设置</h3><label>操作<select v-model="action" :disabled="!!editingField"><option v-for="(label,id) in actionOptions" :key="id" :value="id">{{label}}</option></select></label></div>
              <section v-if="action==='revoke'">
                <p>撤销后该配置集的生效配置将清空，所有在线客户端会收到墓碑并删除本地快照；离线客户端重启后也会拒绝旧缓存。</p>
                <p>需要恢复时，可在撤销后选择历史版本执行「恢复发布」。</p>
              </section>
              <section v-if="action==='restore'">
                <p>当前配置集已撤销。恢复发布会将所选历史快照复制为新版本，并重新下发到所有客户端。</p>
                <label>恢复来源版本<input v-model.number="source" type="number" min="1" :max="selected.LATEST" required></label>
              </section>
              <section v-if="['publish','expand'].includes(action)" class="gray-box"><h3>灰度</h3>
                <p v-if="selected?.CANDIDATE">当前灰度 v{{selected.CANDIDATE}} · {{currentIps.length ? currentIps.join('，') : selected.PERCENTAGE+'%'}}</p>
                <div class="gray-modes"><label v-for="mode in [['all','全量发布'],['percent','按百分比'],['ip','自定义 IP']]" :key="mode[0]"><input type="radio" v-model="grayMode" :value="mode[0]" :disabled="!selected?.STABLE && mode[0]!=='all'">{{mode[1]}}</label></div>
                <label v-if="grayMode==='percent'">灰度百分比（%）<input v-model.number="percentage" type="number" min="1" max="99" required></label>
                <template v-if="grayMode==='ip'">
                  <div class="row"><strong>当前在线 IP</strong><button type="button" :disabled="ipLoading" @click="loadOnlineIps">刷新列表</button></div>
                  <small v-if="ipLoading">正在读取在线 IP…</small><small v-else-if="ipError" class="bad">{{ipError}}</small><small v-else-if="!onlineIps.length">当前配置集暂无在线 IP</small>
                  <small v-if="onlineIps.length">执行发布时，若已覆盖此配置集的全部在线 IP，将自动全量发布。后续上线的实例也将使用新版本。</small>
                  <div class="gray-modes"><label v-for="ip in onlineIps" :key="ip"><input type="checkbox" v-model="selectedIps" :value="ip" :disabled="ipLoading">{{ip}}</label></div></template>
              </section>
              <section v-if="action==='rollbackKeys'">
                <p>{{selected?.CANDIDATE ? '本次只更新灰度候选版本，沿用当前灰度范围。' : '本次将所选配置项发布到稳定版本。'}}</p>
                <label>历史来源版本<input v-model.number="source" type="number" min="1" :max="selected.LATEST-1" required></label>
                <button type="button" @click="run(previewRollback)">预览回滚差异</button>
                <FieldDiff v-if="rollbackDiff" :changes="rollbackDiff" :before="'当前 v'+selected.LATEST" :after="'历史 v'+source">
                  <template #select="{ item }"><input type="checkbox" v-model="rollbackKeys" :value="item.key" :aria-label="'回滚 '+item.key"></template>
                </FieldDiff>
                <small v-if="rollbackDiff?.length">已选 {{rollbackKeys.length}} 项</small>
              </section>
              <label>变更原因<input v-model.trim="reason" required maxlength="512" placeholder="填写本次操作的原因"></label>
              </section><p v-if="error" class="bad" role="alert">{{error}}</p>
                <footer><button type="button" @click="releaseDialog.close()">返回列表</button>
                <button class="primary" :disabled="needsIp || (action==='publish' && !selectedChanges.length) || (action==='rollbackKeys' && !rollbackKeys.length) || (action==='restore' && (!Number.isInteger(source) || source<1 || source>selected.LATEST))">{{reviewMode ? '确认提交审批' : '确认'+actions[action]}}</button></footer>
              </dialog>
              </fieldset>
            </form>
            <SiteFailover v-else-if="tab==='机房切换'" :key="workspace" :scope="workspace" :request="request"/>
            <template v-else-if="tab==='实例列表'">
              <ApplicationInstances v-if="selected" :key="workspace+'/'+selected.dataSetId" :data-set-id="selected.dataSetId" :revoked="!!selected.REVOKED" :request="request"/>
              <p v-else class="empty">请选择已发布的配置集</p>
            </template>
            <template v-else-if="tab==='审批单'"><p class="empty" v-if="!waiting.length">暂无待审批命令</p><details v-for="draft in waiting" :key="draft.id"><summary>{{draft.dataSetId}} · {{draft.id}}</summary><pre>{{JSON.stringify(JSON.parse(draft.command), null, 2)}}</pre><p v-if="draft.submittedByMe">你提交了这张审批单，需由同一工作空间的另一位管理员批准。</p><button :disabled="busy || draft.submittedByMe" @click="run(() => approve(draft))">批准并执行</button></details></template>
            <template v-else>
              <div v-if="tab==='发布记录' && latestVersion" class="version-tools">
                <form class="version-tools" @submit.prevent="run(() => compareVersions(left,right))">
                  <label>基线版本（0 为空快照）<input v-model.number="left" type="number" min="0" :max="latestVersion" required @input="comparison=null"></label>
                  <label>目标版本<input v-model.number="right" type="number" min="1" :max="latestVersion" required @input="comparison=null"></label>
                  <button :disabled="busy">对比版本</button>
                </form>
              </div>
              <FieldDiff v-if="tab==='发布记录' && comparison" v-bind="comparison"/>
              <ReleaseHistory v-if="selected" :key="workspace+'/'+selected.dataSetId" :data-set-id="selected.dataSetId"
                :revision="historyRevision" :request="request"/>
              <p v-else class="empty">当前环境暂无配置集</p></template>
            </div>
          </section>
        </div>
      </template>
      <p v-if="error || notice" role="status" class="message" :class="{bad:error}">{{error || notice}}</p>
    </div>
  </main>
</div>
</template>
