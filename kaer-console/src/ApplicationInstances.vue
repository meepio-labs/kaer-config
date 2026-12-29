<script setup>
import {ref, onMounted, onUnmounted} from 'vue'
const props=defineProps({request:Function, dataSetId:{type:String,required:true}, revoked:{type:Boolean,default:false}})
const endpoint='data-sets/'+encodeURIComponent(props.dataSetId)+'/subscription-instances'
const page=ref(1), rows=ref([]), error=ref('')
const total=ref(0), pages=ref(1), targetPage=ref(1)
const pageSizes=[5,10,20,40,50,100], pageSize=ref(10)
const statuses={ONLINE:'在线', OFFLINE:'离线'}
const reasons={REPORT:'收到客户端上报', TIMEOUT:'心跳超时'}
const deleting=ref(''), actionError=ref(''), actionNotice=ref('')
const notifyRetrying=ref('')
let generation=0, timer
async function load() {
  const id=++generation
  try {
    const data=await props.request(endpoint+'/page?'+new URLSearchParams({page:page.value,pageSize:pageSize.value}))
    if (id===generation) {
      if (page.value!==data.page) targetPage.value=data.page
      page.value=data.page
      pages.value=data.pages
      total.value=data.total
      rows.value=data.items
      error.value=''
    }
  } catch(e) { if (id===generation) {error.value=e.message; rows.value=[]} }
}
async function removeOffline(ip) {
  if (deleting.value || !window.confirm('删除离线实例 '+ip+'？该 IP 再次上报此配置集后将自动恢复。')) return
  deleting.value=ip
  actionError.value=''
  actionNotice.value=''
  try {
    await props.request(endpoint+'/delete',{ip})
  } catch(e) {
    actionError.value=e.message
  } finally {
    deleting.value=''
    await load()
  }
}
async function retryNotify(ip, session) {
  const key=session ? ip+'/'+session.INSTANCE+'/'+session.BOOT : ip
  if (notifyRetrying.value) return
  notifyRetrying.value=key
  actionError.value=''
  actionNotice.value=''
  try {
    const payload=session ? {ip, instance:session.INSTANCE, boot:session.BOOT} : {ip}
    const result=await props.request(endpoint+'/notify-retry', payload)
    actionNotice.value=`已提交重新通知（${result.requested} 个会话），等待客户端回报`
    if (session) await readSessions(sessionPage.value)
    await load()
  } catch(e) {
    actionError.value=e.message
    if (session) await readSessions(sessionPage.value)
    else await load()
  } finally {
    notifyRetrying.value=''
  }
}
function goTo(next) {
  if (!Number.isInteger(next) || next<1 || next>pages.value) return
  page.value=targetPage.value=next
  actionError.value=''
  rows.value=[]
  load()
}
onMounted(()=>{load(); timer=setInterval(()=>{if(!document.hidden)load()},10000)})
onUnmounted(()=>{++sessionGeneration;++logGeneration;++generation;clearInterval(timer)})
const logDialog=ref(null), selectedIp=ref(''), entries=ref([]), logError=ref('')
const reading=ref(false), hasMore=ref(false)
let logGeneration=0

const sessionDialog=ref(null), sessionIp=ref(''), sessionPage=ref(1), sessionRows=ref([])
const sessionLoading=ref(false), sessionError=ref(''), moreSessions=ref(false)
let sessionGeneration=0

function version(value, revoked = false) {
  if (value==null) return '暂无回报'
  if (value===0) return revoked ? '已撤销' : '尚无版本'
  return 'V'+value
}
const loadStates={WAITING:'等待加载', TIMED_OUT:'加载超时', FAILED:'加载失败', CACHED:'缓存恢复', LOADED:'在线加载', REVOKED:'已撤销'}
function notificationLabel(row) {
  if (row.NOTIFY_FAILED_VERSION || row.NOTIFY_ERROR) return '通知失败'
  if (row.NOTIFICATION_PENDING == null) return '未上报队列状态'
  if (row.NOTIFICATION_PENDING) return '通知处理中'
  if (row.LOAD_STATE==='REVOKED') return row.NOTIFIED === row.APPLIED ? '通知完成' : '等待通知确认'
  if (!row.APPLIED) return '等待安装'
  return row.NOTIFIED === row.APPLIED ? '通知完成' : '等待通知确认'
}
function versionSummary(row) {
  if (row.STATUS==='OFFLINE') return '最后上报：'+version(row.LAST_APPLIED, props.revoked)
  if (row.MIN_APPLIED==null) return '暂无活跃回报'
  return row.MIN_APPLIED===row.MAX_APPLIED ? version(row.MIN_APPLIED, props.revoked) : '版本不一致'
}
async function readSessions(pageNumber) {
  const id=++sessionGeneration
  sessionLoading.value=true
  sessionError.value=''
  try {
    const params=new URLSearchParams({ip:sessionIp.value,page:pageNumber})
    const data=await props.request(endpoint+'/sessions?'+params)
    if (id!==sessionGeneration) return
    sessionPage.value=pageNumber
    sessionRows.value=data.items
    moreSessions.value=data.hasMore
  } catch(e) {
    if (id===sessionGeneration) sessionError.value=e.message
  } finally {
    if (id===sessionGeneration) sessionLoading.value=false
  }
}
function showSessions(ip) {
  sessionIp.value=ip
  sessionPage.value=1
  sessionRows.value=[]
  moreSessions.value=false
  sessionDialog.value.showModal()
  readSessions(1)
}

async function readLogs() {
  const id=++logGeneration
  const cursor=entries.value.length ? entries.value[entries.value.length-1].ID : null
  reading.value=true
  logError.value=''
  try {
    const params=new URLSearchParams({ip:selectedIp.value})
    if (cursor) params.set('before',cursor)
    const result=await props.request(endpoint+'/events?'+params)
    if (id===logGeneration) {
      entries.value.push(...result.items)
      hasMore.value=result.hasMore
    }
  } catch(e) {
    if (id===logGeneration) logError.value=e.message
  } finally {
    if (id===logGeneration) reading.value=false
  }
}
function showLogs(ip) {
  selectedIp.value=ip
  entries.value=[]
  hasMore.value=false
  logDialog.value.showModal()
  readLogs()
}
</script>
<template>
  <div class="version-tools">
    <button class="action-info" @click="load">刷新</button>
  </div>
  <p v-if="actionError" role="alert">{{actionError}}</p>
  <p v-if="actionNotice" role="status">{{actionNotice}}</p>
  <p v-if="error" role="alert">{{error}}</p>
  <div v-else-if="rows.length" class="scroll">
    <table><thead><tr><th>客户端 IP</th><th>状态</th><th>快照安装版本</th><th>最后上报</th><th>状态变化时间</th><th>操作</th></tr></thead>
      <tbody><tr v-for="row in rows" :key="row.IP">
        <td><code>{{row.IP}}</code></td><td><span class="status-badge" :class="row.STATUS.toLowerCase()">{{statuses[row.STATUS]}}</span></td>
        <td><button class="version-link" :class="{mixed:row.STATUS==='ONLINE' && row.MIN_APPLIED!==row.MAX_APPLIED}" :aria-label="row.IP+' 会话详情：'+versionSummary(row)" @click="showSessions(row.IP)">{{versionSummary(row)}}</button></td><td>{{row.SEEN || '—'}}</td><td>{{row.CHANGED || '—'}}</td>
        <td class="instance-actions"><button class="action-info" @click="showLogs(row.IP)">查询上下线日志</button>
          <button v-if="row.STATUS==='ONLINE' && row.NOTIFY_FAILED" class="action-info" :disabled="!!notifyRetrying" @click="retryNotify(row.IP)">{{notifyRetrying===row.IP?'提交中…':'重新通知'}}</button>
          <button class="action-delete" :disabled="row.STATUS!=='OFFLINE' || !!deleting" :title="row.STATUS==='ONLINE'?'仅离线实例可删除':undefined" @click="removeOffline(row.IP)">删除</button></td>
      </tr></tbody>
    </table>
  </div>
  <p v-else class="empty">当前配置集暂无实例</p>
  <form v-if="total>0 && !error" class="instance-pagination" aria-label="实例列表分页" @submit.prevent="goTo(targetPage)">
    <label>每页<select v-model.number="pageSize" aria-label="每页条数" @change="goTo(1)">
      <option v-for="size in pageSizes" :key="size" :value="size">{{size}} 条</option>
    </select></label>
    <small>共 {{total}} 条 · 第 {{page}} / {{pages}} 页</small>
    <button type="button" :disabled="page<=1" @click="goTo(page-1)">上一页</button>
    <button type="button" :disabled="page>=pages" @click="goTo(page+1)">下一页</button>
    <label>跳至 <input v-model.number="targetPage" type="number" min="1" :max="pages" step="1" required aria-label="目标页码"> 页</label>
    <button type="submit">跳转</button>
  </form>
  <dialog ref="sessionDialog" class="field-dialog review-dialog" aria-labelledby="session-title" @close="++sessionGeneration">
    <header><h3 id="session-title">{{sessionIp}} · 会话详情</h3></header>
    <p v-if="sessionError" role="alert">{{sessionError}}</p>
    <p v-else-if="sessionLoading">正在读取会话…</p>
    <div v-else-if="sessionRows.length" class="scroll"><table>
      <thead><tr><th>实例标识</th><th>启动会话</th><th>状态</th><th>已拉取</th><th>已安装</th><th>加载状态</th><th>已通知</th><th>通知状态</th><th>加载错误</th><th>最后上报</th><th>操作</th></tr></thead>
      <tbody><tr v-for="s in sessionRows" :key="JSON.stringify([s.INSTANCE,s.BOOT])">
        <td>{{s.INSTANCE}}</td><td><code>{{s.BOOT}}</code></td><td><span class="status-badge" :class="s.STATUS.toLowerCase()">{{statuses[s.STATUS]}}</span></td>
        <td>{{s.LOAD_STATE==='REVOKED' && !s.FETCHED ? '不适用' : version(s.FETCHED, s.LOAD_STATE==='REVOKED')}}</td><td>{{version(s.APPLIED, s.LOAD_STATE==='REVOKED')}}</td>
        <td>{{loadStates[s.LOAD_STATE] || s.LOAD_STATE || '未上报'}}</td>
        <td>{{s.LOAD_STATE ? version(s.NOTIFIED, s.LOAD_STATE==='REVOKED') : '未上报'}}</td>
        <td><span class="status-badge" :class="{offline:s.NOTIFY_FAILED_VERSION || s.NOTIFY_ERROR, pending:s.NOTIFICATION_PENDING && !s.NOTIFY_FAILED_VERSION && !s.NOTIFY_ERROR}">{{notificationLabel(s)}}</span>
          <small v-if="s.NOTIFY_FAILED_VERSION || s.NOTIFY_ERROR" class="notify-error">{{version(s.NOTIFY_FAILED_VERSION)}} {{s.NOTIFY_ERROR}}</small></td>
        <td>{{s.ERROR || '—'}}</td><td>{{s.SEEN}}</td>
        <td><button v-if="s.STATUS==='ONLINE' && (s.NOTIFY_FAILED_VERSION || s.NOTIFY_ERROR)" class="action-info" :disabled="!!notifyRetrying" @click="retryNotify(sessionIp, s)">{{notifyRetrying===sessionIp+'/'+s.INSTANCE+'/'+s.BOOT?'提交中…':'重新通知'}}</button><span v-else>—</span></td>
      </tr></tbody></table></div>
    <p v-else class="empty">保留期内暂无会话回报</p>
    <footer><button :disabled="sessionLoading" @click="readSessions(sessionPage)">刷新</button>
      <button :disabled="sessionLoading || sessionPage===1" @click="readSessions(sessionPage-1)">上一页</button>
      <small>第 {{sessionPage}} 页</small><button :disabled="sessionLoading || !moreSessions" @click="readSessions(sessionPage+1)">下一页</button>
      <button type="button" @click="sessionDialog.close()">关闭</button>
    </footer>
  </dialog>
  <dialog ref="logDialog" class="field-dialog review-dialog" aria-labelledby="ip-log-title" @close="++logGeneration">
    <header><h3 id="ip-log-title">{{selectedIp}} · 上下线日志</h3></header>
    <p>默认展示最近 20 条</p>
    <div v-if="entries.length" class="scroll"><table>
      <thead><tr><th>时间</th><th>状态</th><th>原因</th></tr></thead>
      <tbody><tr v-for="entry in entries" :key="entry.ID"><td>{{entry.CHANGED}}</td><td><span class="status-badge" :class="entry.STATUS.toLowerCase()">{{statuses[entry.STATUS]}}</span></td><td>{{reasons[entry.REASON] || entry.REASON}}</td></tr></tbody>
    </table></div>
    <p v-if="logError" role="alert">{{logError}}</p><p v-else-if="reading">正在读取日志…</p><p v-else-if="!entries.length" class="empty">该 IP 暂无上下线记录</p>
    <footer>
      <button v-if="hasMore || logError" :disabled="reading" @click="readLogs">{{logError?'重试':'加载更早记录'}}</button>
      <button type="button" @click="logDialog.close()">关闭</button>
    </footer>
  </dialog>
</template>
<style scoped>
.status-badge { display:inline-block; padding:2px 8px; border-radius:4px; white-space:nowrap; }
.status-badge.online { color:#17643b; background:#def4e8; }
.status-badge.offline { color:#a32232; background:#ffe5e8; }
.notify-error { display:block; overflow-wrap:anywhere; }
.status-badge.pending { color:#76510a; background:#fff1ca; }
.action-info, .instance-pagination button { color:#214f9c; background:#eff5ff; border-color:#adc7ef; }
.action-delete { color:#9d2b32; background:#fff1f1; border-color:#eababe; }
.action-delete:hover:not(:disabled) { color:#852028; border-color:#cc707a; }
.action-delete:disabled, .instance-pagination button:disabled { color:#657184; border-color:#d7dee7; background:#f2f4f7; }
.instance-pagination select { width:auto; }
.instance-pagination { display:flex; flex-wrap:wrap; justify-content:flex-end; align-items:center; gap:8px; margin-top:14px; }
.instance-pagination label { display:inline-flex; align-items:center; gap:5px; }
.instance-pagination input { width:5em; }
.version-link { border:0; background:transparent; color:var(--blue); padding:0; text-decoration:underline; text-underline-offset:3px; }
.version-link.mixed { color:#825609; }
.instance-actions { white-space: nowrap; }
.instance-actions button + button { margin-left: .5rem; }
</style>
