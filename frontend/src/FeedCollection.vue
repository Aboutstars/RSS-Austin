<script setup lang="ts">
import {computed,onBeforeUnmount,onMounted,ref} from 'vue'
import {catalog,entries,sourceFlag} from './feeds'
import type {FeedCatalog,FeedItem} from './feeds'
import {manage,messageOf,qstr,stamp} from './manage'
import Icon from './Icon.vue'

const limit=20
const config=ref<FeedCatalog|null>(null),selected=ref(''),items=ref<FeedItem[]>([])
const source=computed(()=>config.value?.sources.find(s=>s.id===selected.value))
const catalogBusy=ref(false),itemsBusy=ref(false),catalogError=ref(''),itemError=ref('')
let seq=0,itemSeq=0

async function choose(id:string){
 const ticket=++itemSeq
 selected.value=id;items.value=[];itemError.value='';itemsBusy.value=true
 try {
  const raw=await manage<unknown>('/rss/items'+qstr({sourceId:id,limit}))
  if(ticket===itemSeq)items.value=entries(raw,id,limit)
 }catch(err){if(ticket===itemSeq)itemError.value=messageOf(err)}
 finally{if(ticket===itemSeq)itemsBusy.value=false}
}
async function reload(){
 const ticket=++seq, previous=selected.value
 ++itemSeq;items.value=[];itemsBusy.value=false;itemError.value=''
 config.value=null;selected.value='';catalogError.value='';catalogBusy.value=true
 try{
  const result=catalog(await manage<unknown>('/rss/sources'))
  if(ticket!==seq)return
  config.value=result
  const id=result.sources.find(s=>s.id===previous)?.id??result.sources[0]?.id
  if(id)void choose(id)
 }catch(err){if(ticket===seq)catalogError.value=messageOf(err)}
 finally{if(ticket===seq)catalogBusy.value=false}
}
onMounted(reload)
onBeforeUnmount(()=>{seq++;itemSeq++})
</script>
<template>
<div class="feeds">
 <section class="card">
  <div class="card-head"><div><div class="eyebrow">RSS / COLLECTION</div><h2>订阅源 <span v-if="config" class="count">{{config.sources.length}}</span></h2></div>
   <button class="outline" :disabled="catalogBusy" @click="reload"><Icon name="refresh" :size="15"/>刷新视图</button></div>
  <p class="lead">查看本部署配置的订阅源和已经入库的条目。刷新只读取状态，不会触发抓取或发送。</p>
  <p v-if="catalogBusy" role="status">正在读取订阅源…</p>
  <p v-else-if="catalogError" role="alert" class="alert warn">订阅源列表不可用：{{catalogError}}</p>
  <template v-else-if="config">
   <p v-if="!config.enabled" class="alert warn" role="status">采集未启用。已配置的源仍可查询原有入库记录。</p>
   <div v-if="!config.sources.length" class="empty"><Icon name="rss" :size="27"/><strong>当前没有已配置的订阅源</strong><p>请在服务端配置订阅源；本页不接收采集地址。</p></div>
   <ul v-else class="source-list" aria-label="已配置的订阅源">
    <li v-for="s in config.sources" :key="s.id"><button class="source-choice" :aria-pressed="s.id===selected" @click="choose(s.id)">
      <strong>{{s.id}}</strong><span :class="['source-flag',sourceFlag(s.status)[1]]">{{sourceFlag(s.status)[0]}}</span></button></li>
   </ul>
  </template>
 </section>
 <section v-if="source" class="card">
  <div class="card-head"><div><div class="eyebrow">RSS / SOURCE RECORD</div><h2>最近入库条目</h2></div><span class="tag quiet">只读 · 最多 {{limit}} 条</span></div>
  <div class="source-meta">
   <div><small>当前订阅源</small><strong>{{source.id}}</strong></div>
   <div><small>最近一次尝试</small><span>{{stamp(source.lastAttemptMs)}}</span></div>
   <div><small>最近一次成功</small><span>{{stamp(source.lastSuccessMs)}}</span></div>
   <div><small>最近记录 · 新增 / 重复</small><span>{{source.lastAttemptMs===null?'—':source.inserted+' / '+source.duplicates}}</span></div>
  </div>
  <p v-if="sourceFlag(source.status)[1]==='bad'" class="inline-warn">最近采集未成功。下方如有条目，是数据库中已有的记录，不代表本次抓取成功。</p>
  <p v-if="itemsBusy" role="status">正在读取条目…</p>
  <p v-else-if="itemError" role="alert" class="alert warn">条目查询不可用：{{itemError}}</p>
  <div v-else-if="!items.length" class="empty"><Icon name="list" :size="26"/><strong>此源暂未查询到入库条目</strong></div>
  <ol v-else class="items" aria-label="已入库条目">
   <li v-for="item in items" :key="item.itemHash"><article>
    <h3>{{item.title||'未提供标题'}}</h3>
    <p v-if="item.summary" class="summary">{{item.summary}}</p>
    <details><summary>条目详情</summary>
     <dl><dt>条目标识</dt><dd><code>{{item.itemHash}}</code></dd>
     <dt>来源链接</dt><dd>{{item.link||'未提供'}}</dd>
     <dt>来源发布时间</dt><dd>{{stamp(item.publishedMs)}}</dd>
     <dt>入库时间</dt><dd>{{stamp(item.collectedMs)}}</dd></dl></details>
   </article></li>
  </ol>
 </section>
</div>
</template>
<style scoped>
.feeds{display:grid;gap:18px}.lead{margin:0 0 18px;color:var(--muted);font-size:14px}.source-list,.items{list-style:none;padding:0;margin:0}.source-list{display:flex;gap:8px;flex-wrap:wrap}.source-choice{display:flex;align-items:center;gap:10px;border:1px solid var(--line);border-radius:8px;padding:9px 12px;background:#fff;color:inherit;max-width:100%}.source-choice strong,.source-meta strong{overflow-wrap:anywhere}.source-choice[aria-pressed=true]{border-color:#8564b4;background:#f5f1fa}.source-flag{font-size:12px;color:#60546d}.source-flag.good{color:#286740}.source-flag.bad{color:#97394a}.source-meta{display:grid;grid-template-columns:repeat(auto-fit,minmax(165px,1fr));gap:10px 18px;padding:13px 0;margin-bottom:13px;border-block:1px solid var(--line)}.source-meta>div{display:grid;gap:4px}.source-meta small,dt{color:var(--muted)}.source-meta span{font-size:13px}.items li{border-bottom:1px solid var(--line);padding:14px 0;overflow-wrap:anywhere}.items li:last-child{border-bottom:0}.items h3{font-size:16px;margin:0}.summary{white-space:pre-line;color:var(--muted);margin:7px 0;font-size:14px}.items details{font-size:13px;margin-top:7px}.items summary{cursor:pointer;color:#69458e}.items dl{display:grid;grid-template-columns:auto 1fr;gap:5px 12px}.items dd{margin:0;min-width:0}
</style>
