<script setup lang="ts">
import {computed,onBeforeUnmount,onMounted,ref} from 'vue'
import Field from './Field.vue'
import Icon from './Icon.vue'
import {catalog} from './feeds'
import {channelLabel,manage,ManagementError,messageOf,qstr,stamp} from './manage'
import {attemptSummary,displayEvent,parseTrace,requestLocal} from './model'
import type {Dep,Trace} from './model'
import {deliveryList,deliveryState,modeText,ruleList} from './subscriptions'
import type {Delivery,Rule,Subscription} from './subscriptions'

const props=defineProps<{section:'subscriptions'|'deliveries'}>()
const rules=ref<Subscription[]>([]),deliveries=ref<Delivery[]>([]),sourceIds=ref<string[]>([]),sourceIssue=ref('')
const lastOK=ref(false),loading=ref(false),working=ref(false),error=ref(''),success=ref(''),field=ref('')
const editor=ref<Rule|null>(null),editId=ref<number|null>(null),subFilter=ref<string|number>(''),limit=ref(50)
const trace=ref<Trace|null>(null),traceRow=ref<Delivery|null>(null),traceIssue=ref(''),traceBusy=ref(false)
let ticket=0,traceTicket=0
const rulePage=computed(()=>props.section==='subscriptions')
function dep(row:Delivery):Dep{return {id:'current',label:'当前实例',channel:row.channel,origin:window.location.origin,mode:'local-backend',targetAliases:[]}}
function clearTrace(){++traceTicket;trace.value=null;traceRow.value=null;traceIssue.value='';traceBusy.value=false}
async function load(){
 const seq=++ticket;loading.value=true;lastOK.value=false;error.value='';clearTrace()
 try{
  if(rulePage.value){
   const [a,b]=await Promise.allSettled([manage<unknown>('/rss/subscriptions'),manage<unknown>('/rss/sources')])
   if(seq!==ticket)return
   sourceIssue.value='';sourceIds.value=[]
   try{if(b.status==='rejected')throw b.reason;sourceIds.value=catalog(b.value).sources.map(v=>v.id)}catch(e){sourceIssue.value=messageOf(e)}
   if(a.status==='rejected')throw a.reason;rules.value=ruleList(a.value)
  }else{
   const subscriptionId=String(subFilter.value).trim()
   if(subscriptionId&&(!/^\d+$/.test(subscriptionId)||!Number.isSafeInteger(Number(subscriptionId))||Number(subscriptionId)<1))throw Error('订阅规则 ID 必须是有效的正整数。')
   const r=await manage<unknown>('/rss/deliveries'+qstr({subscriptionId,limit:limit.value}))
   if(seq!==ticket)return;deliveries.value=deliveryList(r)
  }
  lastOK.value=true
 }catch(e){if(seq===ticket){error.value=messageOf(e);rules.value=[];deliveries.value=[]}}finally{if(seq===ticket)loading.value=false}
}
function clean(r:Rule):Rule{return {name:r.name.trim(),sourceId:r.sourceId,keyword:r.keyword.trim(),mode:r.mode,channel:r.channel,receiver:r.receiver.trim(),quiet:r.quiet,enabled:r.enabled}}
function edit(r?:Subscription){
 editId.value=r?.id??null;editor.value=r?clean(r):{name:'',sourceId:sourceIds.value[0]||'',keyword:'',channel:'EMAIL',receiver:'',mode:'REALTIME',quiet:false,enabled:true}
 error.value='';success.value='';field.value=''
}
function errFor(key:string){return field.value===key?error.value:undefined}
async function change(action:()=>Promise<unknown>,notice:string){
 if(working.value)return
 working.value=true;field.value='';error.value='';success.value=''
 try{await action();editor.value=null;success.value=notice;await load()}catch(e){error.value=messageOf(e);if(e instanceof ManagementError)field.value=e.field||''}finally{working.value=false}
}
function save(){
 if(!editor.value)return
 const id=editId.value,payload=clean(editor.value)
 if(!sourceIds.value.includes(payload.sourceId)){error.value='请选择服务端已配置的订阅源。';field.value='sourceId';return}
 if(id!==null&&!window.confirm('保存修改可能取消尚未提交的旧投递，已进入渠道的消息不受影响。继续？'))return
 void change(()=>manage('/rss/subscriptions'+(id===null?'':'/'+id),id===null?'POST':'PUT',payload),'订阅规则已保存。')
}
function toggle(r:Subscription){
 if(!window.confirm(r.enabled?'暂停此规则并取消尚未提交的投递？':'恢复此规则以匹配后续采集的内容？'))return
 void change(()=>manage('/rss/subscriptions/'+r.id,'PUT',{...clean(r),enabled:!r.enabled}),r.enabled?'订阅规则已暂停。':'订阅规则已启用。')
}
function remove(r:Subscription){if(window.confirm('删除此订阅规则？历史投递不会因此撤回。'))void change(()=>manage('/rss/subscriptions/'+r.id,'DELETE'),'订阅规则已删除。')}
function retry(r:Delivery){if(r.state!=='REJECTED'||!window.confirm('仅将这条明确被拒绝的投递放回队列，不会重跑整批。继续？'))return;void change(()=>manage('/rss/deliveries/'+encodeURIComponent(r.messageId)+'/retry','POST'),'已请求重新排队，请以刷新后的状态为准。')}
async function inspect(r:Delivery){
 if(!window.confirm('请确认当前地址是原发送部署。继续仅查询该实例上的追踪，不会重发消息。'))return
 clearTrace();const key=traceTicket;traceRow.value=r;traceBusy.value=true
 try{const rep=await requestLocal(dep(r),'/local/trace/query',{messageId:r.messageId});if(rep.status!==200)throw Error('追踪服务未返回成功响应（HTTP '+rep.status+'）。');const t=parseTrace(rep.body);if(key===traceTicket)trace.value=t}catch(e){if(key===traceTicket)traceIssue.value=messageOf(e)}finally{if(key===traceTicket)traceBusy.value=false}
}
onMounted(load);onBeforeUnmount(()=>{ticket++;clearTrace()})
</script>
<template>
<div class="subdesk">
<section v-if="rulePage && editor" class="card">
 <div class="card-head"><div><div class="eyebrow">RSS / RULE EDITOR</div><h2>{{editId===null?'新建订阅规则':'编辑订阅规则'}}</h2></div><button class="outline" :disabled="working" @click="editor=null;error=''">返回列表</button></div>
 <form class="editor-form" @submit.prevent="save"><fieldset :disabled="working">
  <Field label="规则名称" for-id="rss-rule-name" :error="errFor('name')"><input id="rss-rule-name" v-model="editor.name" required></Field>
  <Field label="订阅源" for-id="rss-rule-source" :error="errFor('sourceId')"><select id="rss-rule-source" v-model="editor.sourceId" required><option disabled value="">选择已配置来源</option><option v-for="id in sourceIds" :key="id" :value="id">{{id}}</option></select></Field>
  <Field label="匹配关键词" for-id="rss-rule-keyword" :error="errFor('keyword')"><input id="rss-rule-keyword" v-model="editor.keyword" placeholder="留空匹配所有条目"><small>匹配标题或摘要，不区分大小写。</small></Field>
  <Field label="投递模式" for-id="rss-rule-mode" :error="errFor('mode')"><select id="rss-rule-mode" v-model="editor.mode"><option value="REALTIME">实时通知</option><option value="DAILY">每日汇总</option></select></Field>
  <Field label="消息渠道" for-id="rss-rule-channel" :error="errFor('channel')"><select id="rss-rule-channel" v-model="editor.channel" @change="editor.receiver=''"><option value="EMAIL">QQ 邮箱</option><option value="FEISHU">飞书机器人</option></select></Field>
  <Field :label="editor.channel==='EMAIL'?'单个接收邮箱':'已批准的群别名'" for-id="rss-rule-receiver" :error="errFor('receiver')"><input id="rss-rule-receiver" v-model="editor.receiver" :type="editor.channel==='EMAIL'?'email':'text'" required autocomplete="off" :placeholder="editor.channel==='EMAIL'?'reader@example.test':'例如：dev-team'"><small>凭据只在服务端配置；这里不是授权码或 Webhook。</small></Field>
  <label class="checkline"><input id="rss-rule-quiet" type="checkbox" v-model="editor.quiet">夜间免打扰（上海时间 22:00–次日 09:00）</label>
  <label class="checkline"><input id="rss-rule-enabled" type="checkbox" v-model="editor.enabled">启用规则</label>
 </fieldset><p v-if="error" role="alert" class="alert warn">{{error}}</p>
 <button class="primary" type="submit" :disabled="working||!sourceIds.length">{{working?'正在保存…':'保存订阅规则'}}</button>
 </form>
</section>
<section v-else-if="rulePage" class="card">
 <div class="card-head"><div><div class="eyebrow">RSS / SUBSCRIPTIONS</div><h2>订阅规则列表</h2></div><div class="table-actions"><button class="outline" :disabled="loading||working" @click="load">刷新规则</button><button class="primary" :disabled="!lastOK||!sourceIds.length||loading||working" @click="edit()">新建规则</button></div></div>
 <p class="manage-sub">将订阅源中的新内容按关键词分发给指定接收者。规则保存在服务端；启用规则可能产生投递。</p>
 <p v-if="sourceIssue" class="alert warn" role="alert">订阅源列表不可用：{{sourceIssue}}</p><p v-else-if="lastOK&&!sourceIds.length" class="alert warn">需先在服务端配置订阅源，才能新建规则。</p>
 <p v-if="success" class="ok-note" role="status">{{success}}</p><p v-if="error" class="alert warn" role="alert">{{error}}</p>
 <p v-if="loading" role="status">正在读取订阅规则…</p>
 <div v-else-if="lastOK&&rules.length" class="scroll-table"><table><thead><tr><th>规则 / 来源</th><th>关键词 / 模式</th><th>渠道 / 接收者</th><th>状态</th><th>操作</th></tr></thead><tbody><tr v-for="r in rules" :key="r.id"><td><strong>{{r.name}}</strong><small>#{{r.id}} · {{r.sourceId}}</small></td><td>{{r.keyword||'全部内容'}}<small>{{modeText(r.mode)}}{{r.quiet?' · 夜间免打扰':''}}</small></td><td>{{channelLabel(r.channel)}}<small>{{r.receiver}}</small></td><td><span class="tag" :class="{quiet:!r.enabled}">{{r.enabled?'已启用':'已暂停'}}</span></td><td><div class="table-actions"><button class="text-btn" :disabled="working||!!sourceIssue" @click="edit(r)">编辑</button><button class="text-btn" :disabled="working" @click="toggle(r)">{{r.enabled?'暂停':'启用'}}</button><button class="text-btn danger" :disabled="working" @click="remove(r)">删除</button></div></td></tr></tbody></table></div>
 <div v-else-if="lastOK" class="empty"><Icon name="rss"/><strong>暂无订阅规则</strong></div>
</section>
<section v-else class="card">
 <div class="card-head"><div><div class="eyebrow">RSS / DELIVERY OUTBOX</div><h2>订阅投递记录</h2></div><span class="tag quiet">当前业务库</span></div>
 <p class="manage-sub">这里显示持久化队列的提交状态。Kafka 已受理不代表渠道已受理，更不代表用户收到。</p>
 <form class="admin-filter" @submit.prevent="load"><Field label="订阅规则 ID" for-id="rss-filter-id"><input id="rss-filter-id" v-model="subFilter" type="number" min="1" step="1" placeholder="全部规则"></Field><Field label="显示条数" for-id="rss-filter-limit"><select id="rss-filter-limit" v-model.number="limit"><option :value="20">20</option><option :value="50">50</option><option :value="100">100</option></select></Field><button class="outline" :disabled="loading||working">查询投递</button></form>
 <p v-if="success" class="ok-note" role="status">{{success}}</p><p v-if="error" class="alert warn" role="alert">{{error}}</p><p v-if="loading" role="status">正在读取投递记录…</p>
 <div v-else-if="lastOK&&deliveries.length" class="scroll-table"><table><thead><tr><th>消息 ID / 规则</th><th>接收者 / 渠道</th><th>提交状态</th><th>时间 / 计数</th><th>操作</th></tr></thead><tbody><tr v-for="r in deliveries" :key="r.messageId"><td><code>{{r.messageId}}</code><small>规则 #{{r.subscriptionId}} · {{modeText(r.mode)}}</small></td><td>{{r.receiver}}<small>{{channelLabel(r.channel)}}</small></td><td>{{deliveryState(r.state)}}<small v-if="r.state==='UNKNOWN'">先核对证据，不自动重发</small></td><td>{{stamp(r.createdMs)}}<small>计划不早于 {{stamp(r.dueMs)}}</small><small>{{r.itemCount}} 条内容 · {{r.attempts}} 次提交尝试</small></td><td><div class="table-actions"><button class="text-btn" :disabled="working" @click="inspect(r)">查本实例证据</button><button v-if="r.state==='REJECTED'" class="text-btn" :disabled="working" @click="retry(r)">重新排队</button></div></td></tr></tbody></table></div>
 <div v-else-if="lastOK" class="empty"><Icon name="send"/><strong>暂无匹配的投递记录</strong></div>
</section>
<section v-if="traceRow" class="card trace-panel"><div class="card-head"><div><div class="eyebrow">RSS / TRACE EVIDENCE</div><h2>本实例追踪证据</h2></div><button class="outline" @click="clearTrace">关闭</button></div><code>{{traceRow.messageId}}</code>
<p v-if="traceBusy" role="status">正在查询证据…</p><p v-else-if="traceIssue" class="alert warn" role="alert">{{traceIssue}} 不能据此判断投递结果。</p>
<template v-else-if="trace"><p v-if="!trace.attempts.length">暂未观察到记录（{{trace.evidence}}）；这不等于发送失败。</p>
<article v-for="(a,ix) in trace.attempts" :key="ix"><strong>{{a.kind}} · {{attemptSummary(a,dep(traceRow)).label}}</strong><small>{{a.attemptId}}</small><p v-if="attemptSummary(a,dep(traceRow)).warning" class="alert warn">{{attemptSummary(a,dep(traceRow)).warning}}</p><ul><li v-for="(n,i) in a.nodes" :key="i">{{displayEvent(n.stage,n.status)}} · <code>{{n.stage}} / {{n.status}}</code> · {{stamp(n.occurredAtMs)}}</li></ul></article></template>
</section>
</div>
</template>
<style scoped>
.subdesk{display:grid;gap:16px}.editor-form fieldset{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:0 20px;border:0;padding:0;margin:0 0 20px}.checkline{display:flex;align-items:center;gap:8px;font-size:14px;padding:8px 0}.checkline input{width:16px;min-height:16px;height:16px;accent-color:var(--purple)}small{display:block;color:var(--muted);font-size:12px;margin-top:4px}.table-actions{flex-wrap:wrap}.subdesk td{max-width:290px;overflow-wrap:anywhere}.subdesk td code,.trace-panel>code{overflow-wrap:anywhere;white-space:normal}.trace-panel article{margin-top:14px;border-top:1px solid var(--line);padding-top:12px}.trace-panel li{font-size:13px;margin:4px 0}@media(max-width:720px){.editor-form fieldset{grid-template-columns:1fr}}
</style>
