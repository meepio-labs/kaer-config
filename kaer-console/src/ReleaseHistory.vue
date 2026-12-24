<script setup>
import { ref, watch } from 'vue'

const props = defineProps({dataSetId: String, revision: Number, request: Function})
const rows = ref([]), page = ref(1), pages = ref(1), total = ref(0), targetPage = ref(1)
const pageSizes = [5,10,20,40,50,100], pageSize = ref(10)
const loading = ref(false), error = ref('')
const historyColumns = [['REVISION','修订'],['VERSION','版本'],['ACTION','操作'],['DURABILITY','持久化状态'],['OPERATOR','操作人'],['REASON','原因'],['CREATED_AT','时间']]
const durability = {PENDING:'待异地确认',CONFIRMED:'灾备已确认',LOCAL:'仅本地',REPLICATED:'副本已落库',LEGACY:'历史记录'}
let generation = 0

async function goTo(next) {
  if (!Number.isInteger(next) || next < 1 || next > pages.value) return
  const id = ++generation
  loading.value = true
  error.value = ''
  try {
    const query = new URLSearchParams({page:next, pageSize:pageSize.value, revision:props.revision})
    const data = await props.request('data-sets/'+encodeURIComponent(props.dataSetId)+'/history/page?'+query)
    if (id !== generation) return
    rows.value = data.items
    page.value = targetPage.value = data.page
    pages.value = data.pages
    total.value = data.total
  } catch (e) {
    if (id === generation) error.value = e.message
  } finally {
    if (id === generation) loading.value = false
  }
}
watch(() => props.revision, () => goTo(1), {immediate:true})
</script>
<template>
  <p v-if="error" role="alert">{{error}} <button @click="goTo(1)">重试</button></p>
  <p v-else-if="loading" class="empty">正在加载发布记录…</p>
  <div v-else-if="rows.length" class="scroll"><table><thead><tr><th v-for="[key,label] in historyColumns" :key="key">{{label}}</th></tr></thead>
                <tbody><tr v-for="row in rows" :key="row.REVISION"><td v-for="[key] in historyColumns" :key="key">{{key==='DURABILITY' ? durability[row[key]] : key==='VERSION' && row.ACTION==='revoke' ? '已撤销' : row[key] ?? '—'}}</td></tr></tbody>
              </table></div>
  <p v-else class="empty">暂无发布记录</p>
  <form v-if="total>0 && !error && !loading" class="instance-pagination" aria-label="发布记录分页" @submit.prevent="goTo(targetPage)">
    <button type="button" @click="goTo(page)">刷新状态</button>
    <label>每页<select v-model.number="pageSize" aria-label="每页条数" @change="goTo(1)">
      <option v-for="size in pageSizes" :key="size" :value="size">{{size}} 条</option>
    </select></label>
    <small>共 {{total}} 条 · 第 {{page}} / {{pages}} 页</small>
    <button type="button" :disabled="page<=1" @click="goTo(page-1)">上一页</button>
    <button type="button" :disabled="page>=pages" @click="goTo(page+1)">下一页</button>
    <label>跳至 <input v-model.number="targetPage" type="number" min="1" :max="pages" step="1" required aria-label="目标页码"> 页</label>
    <button type="submit">跳转</button>
  </form>
</template>
<style scoped>
.instance-pagination { display:flex; flex-wrap:wrap; justify-content:flex-end; align-items:center; gap:8px; margin-top:14px; }
.instance-pagination label { display:inline-flex; align-items:center; gap:5px; }
.instance-pagination select { width:auto; }
.instance-pagination input { width:5em; }
</style>
