<script setup lang="ts">
import {computed,ref,watch} from 'vue'
import Field from './Field.vue'
import Icon from './Icon.vue'
import {evidenceLabel,manage,messageOf,qstr,stageLabel,stamp,today} from './manage'
import type {Id,Rollup} from './manage'
const props=defineProps<{scope:'template'|'user'|'sms';initialId?:Id}>()
const term=ref(''),date=ref(today()),result=ref<Rollup|null>(null),error=ref(''),busy=ref(false),stage=ref(''),snapshot=ref('');let token=0
const title=computed(()=>props.scope==='template'?'按模板查询':props.scope==='user'?'按接收者查询':'短信渠道未接入')
const grouped=computed(()=>Object.entries(result.value?.counts||{}).filter(([,n])=>Number.isFinite(n)&&n>=0).sort((a,b)=>b[1]-a[1]))
const max=computed(()=>Math.max(1,...grouped.value.map(x=>x[1])))
const channelGroups=computed(()=>Object.entries(result.value?.channelCounts||{}).filter(([,n])=>Number.isFinite(n)&&n>=0).sort((a,b)=>b[1]-a[1]))
const channelMax=computed(()=>Math.max(1,...channelGroups.value.map(x=>x[1])))
const list=computed(()=>(result.value?.rows||[]).filter(r=>!stage.value||stage.value===r.stage))
let last=''
watch(()=>[props.scope,props.initialId] as const,([scope,id])=>{token++;term.value=scope==='template'&&id!==undefined?String(id):'';result.value=null;error.value='';busy.value=false;stage.value='';snapshot.value='';last='';if(scope==='template'&&id!==undefined)void query()}, {immediate:true})
async function query(){
 if(props.scope==='sms'||busy.value)return
 const input=term.value.trim();if(!input||!date.value)return
 const n=++token;last=input;const day=date.value;const scope=props.scope
 busy.value=true;result.value=null;error.value='';stage.value='';snapshot.value=''
 try{
  const r=await manage<Rollup>('/traces/'+scope+qstr(scope==='template'?{templateId:input,date:day}:{receiver:input,date:day}))
  if(n!==token)return
  if(!r||typeof r.counts!=='object'||r.counts===null||!Array.isArray(r.rows))throw Error('追踪响应缺少统计或明细，不能视为没有记录。')
  result.value=r;snapshot.value=(r.date||day)+' UTC'
 }catch(e){if(n===token)error.value=messageOf(e)}finally{if(n===token)busy.value=false}
}
</script>
<template>
<div v-if="scope==='sms'" class="card management-page"><div class="card-head"><div><div class="eyebrow">TRACE / SMS</div><h2>{{title}}</h2></div><span class="tag quiet">未接入</span></div><div class="empty"><Icon name="trace" :size="30"/><strong>暂不提供短信追踪</strong><p>当前只有 QQ 邮箱和飞书机器人，不展示模拟短信数据。</p></div></div>
<div v-else class="stack">
 <section class="card management-page">
  <div class="card-head"><div><div class="eyebrow">TRACE / {{scope.toUpperCase()}}</div><h2>{{title}}</h2></div><Icon name="trace"/></div>
  <form class="admin-filter" @submit.prevent="query"><Field :label="scope==='template'?'模板 ID':'接收者'" for-id="analytics-term"><input id="analytics-term" v-model="term" :type="scope==='template'?'number':'text'" :min="scope==='template'?1:undefined" required :placeholder="scope==='template'?'输入服务端模板 ID':'发送时使用的邮箱或群别名'" autocomplete="off"></Field>
  <Field label="日期（UTC）" for-id="analytics-date"><input id="analytics-date" v-model="date" type="date" required></Field><button class="primary" :disabled="busy">{{busy?'查询中…':'查询追踪'}}</button></form>
  <p v-if="error" class="alert warn" role="alert">{{error}}</p>
 </section>
 <section class="card management-page">
  <div class="card-head"><div><div class="eyebrow">OUTCOMES / OBSERVED</div><h2>阶段分布 <span class="tag">管理提交</span></h2></div><span v-if="snapshot" class="tag">{{snapshot}}</span></div>
  <div v-if="grouped.length" class="bar-chart" role="list" aria-label="阶段统计">
   <div v-for="[name,n] in grouped" :key="name" class="chart-row" role="listitem">
    <span>{{stageLabel(name)}} <code :title="name">{{name}}</code></span>
    <progress :aria-label="stageLabel(name)" :max="max" :value="n"></progress><strong>{{n}}</strong>
   </div>
  </div>
  <div v-else class="empty compact"><Icon name="trace" :size="24"/><strong>{{result?'此条件下暂无观测记录':'暂无查询结果'}}</strong><p>{{result?'该统计不等于投递成功或失败。':'请按发送时使用的条件查询管理台记录。'}}</p></div>
  <p class="micro">仅汇总此服务返回的阶段事件，不代表渠道最终送达；“Kafka 已受理”不是用户已收到。</p>
 </section>
 <section v-if="result" class="card management-page">
  <div class="card-head"><div><div class="eyebrow">EVIDENCE / CHANNEL</div><h2>渠道证据 <span class="tag">独立统计</span></h2></div></div>
  <div v-if="channelGroups.length" class="bar-chart channel-chart" role="list" aria-label="渠道证据统计">
   <div v-for="[name,n] in channelGroups" :key="name" class="chart-row" role="listitem"><span>{{evidenceLabel(name)}} <code>{{name}}</code></span>
    <progress :aria-label="evidenceLabel(name)" :max="channelMax" :value="n"></progress><strong>{{n}}</strong></div>
  </div>
  <div v-else class="empty compact"><strong>没有可用的渠道证据</strong><p>未查询或没有记录时，不推断送达。</p></div>
  <p class="micro">独立于管理提交阶段。SMTP、飞书或 Mock 受理不代表收件、已读或真实投递。</p>
 </section>
 <section v-if="result" class="card management-page">
  <div class="card-head"><div><div class="eyebrow">TRACE / ROWS</div><h2>追踪明细</h2></div><div class="filter-stage"><label for="analytics-stage">阶段</label><select id="analytics-stage" v-model="stage"><option value="">全部</option><option v-for="[s] in grouped" :key="s" :value="s">{{stageLabel(s)}}</option></select></div></div>
  <div v-if="list.length" class="scroll-table"><table><thead><tr><th>消息 ID</th><th>接收者</th><th>管理阶段</th><th>渠道证据</th><th>观测时间</th></tr></thead><tbody><tr v-for="(r,i) in list" :key="i"><td><code>{{r.messageId||'—'}}</code></td><td>{{r.receiver||'—'}}</td><td><span class="tag">{{stageLabel(r.stage||'—')}}</span></td><td>{{evidenceLabel(r.channelEvidence||'NOT_QUERIED')}}</td><td>{{stamp(r.at)}}</td></tr></tbody></table></div><p v-else class="micro">没有匹配明细。</p>
 </section>
</div>
</template>
