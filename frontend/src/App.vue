<script setup lang="ts">
import {computed,nextTick,onMounted,onUnmounted,reactive,ref} from 'vue'
import Icon from './Icon.vue'
import Field from './Field.vue'
import TemplateLibrary from './TemplateLibrary.vue'
import ManagedTemplates from './ManagedTemplates.vue'
import AccountManager from './AccountManager.vue'
import FeedCollection from './FeedCollection.vue'
import SubscriptionDesk from './SubscriptionDesk.vue'
import RecoveryDesk from './RecoveryDesk.vue'
import ManagementTrace from './ManagementTrace.vue'
import type {Id} from './manage'
import type {Template} from './templates'
import {attemptSummary,channels,createFixture,deploymentName,deploymentRef,displayEvent,displayStage,draft,labels,loadRows,makePayload,nameOf,newID,orderRows,outcome,parseTrace,readConfig,requestLocal,sameDeployment,scenarios,storageKey} from './model'
import type {Channel,Dep,Draft,Feedback,LogRow,Scenario,Trace} from './model'

const origin=window.location.origin
const pages=[
 {id:'templates',label:'消息模板',group:'消息管理',icon:'list'},
 {id:'send',label:'发送消息',group:'消息管理',icon:'send'},
 {id:'feeds',label:'RSS 采集',group:'订阅内容',icon:'rss'},
 {id:'subscriptions',label:'订阅规则',group:'订阅内容',icon:'list'},
 {id:'deliveries',label:'订阅投递',group:'订阅内容',icon:'send'},
 {id:'recovery',label:'运行恢复',group:'追踪与记录',icon:'refresh'},
 {id:'history',label:'本机记录',group:'追踪与记录',icon:'history'},
 {id:'trace',label:'消息追踪',group:'追踪与记录',icon:'trace'},
 {id:'templateTrace',label:'模板追踪',group:'追踪与记录',icon:'trace'},
 {id:'userTrace',label:'用户追踪',group:'追踪与记录',icon:'trace'},
 {id:'smsTrace',label:'短信追踪',group:'追踪与记录',icon:'trace'},
 {id:'channels',label:'渠道配置',group:'渠道管理',icon:'channels'},
 {id:'accounts',label:'账号管理',group:'渠道管理',icon:'channels'},
 {id:'materials',label:'素材管理',group:'渠道管理',icon:'box'}
] as const
const navGroups=['消息管理','订阅内容','追踪与记录','渠道管理']
type Page=typeof pages[number]['id']
const page=ref<Page>('templates'),menu=ref(false),defs=ref<Dep[]>([]),depId=ref(''),fatal=ref(''),loading=ref(true),sc=ref<Scenario>('normal'),hint=ref(''),busy=ref(false)
const isManagement=computed(()=>['templates','accounts','feeds','subscriptions','deliveries','recovery','templateTrace','userTrace','smsTrace','materials'].includes(page.value))
const pageInfo=computed(()=>pages.find(p=>p.id===page.value)!)
const d=computed(()=>defs.value.find(v=>v.id===depId.value)),drafts=reactive(new Map<string,Draft>()), f=computed(()=>d.value?drafts.get(d.value.id):null)
const results=reactive(new Map<string,{feedback:Feedback,id:string}>()), feedback=computed(()=>results.get(depId.value)),errors=ref<Record<string,string>>({})
const fixture=createFixture(), rows=ref<LogRow[]>([]), storeWarning=ref(''), confirmClear=ref(false)
const historyId=ref(''), historyChannel=ref<Channel|''>(''), historyStatus=ref<Feedback['state']|''>('')
const filteredRows=computed(()=>rows.value.filter(r=>r.id.toLowerCase().includes(historyId.value.trim().toLowerCase())&&
 (!historyChannel.value||r.channel===historyChannel.value)&&(!historyStatus.value||r.status===historyStatus.value)))
const qChan=ref<Channel>('EMAIL'), qDep=ref(''), qId=ref(''), qOutage=ref(false), qBusy=ref(false), qResult=ref<Trace|null>(null),qError=ref(''),qStamp=ref(''),qToken=ref(0)
const qd=computed(()=>defs.value.find(x=>x.id===qDep.value&&x.channel===qChan.value))
let timer:ReturnType<typeof setTimeout>
function notify(t:string){hint.value=t;clearTimeout(timer);timer=setTimeout(()=>hint.value='',2300)}
const draftsView=ref(false),templateIdTrace=ref<Id>(),traceFocus=ref(0),qUnbound=ref(false)
function go(p:Page){page.value=p;menu.value=false;confirmClear.value=false;window.scrollTo(0,0)}
function navigate(p:Page){if(p==='templates')draftsView.value=false;if(p==='templateTrace'){templateIdTrace.value=undefined;traceFocus.value++}go(p)}
function traceTemplate(id:Id){templateIdTrace.value=id;traceFocus.value++;go('templateTrace')}
function setDep(id:string){const v=defs.value.find(x=>x.id===id);if(!v)return;depId.value=id;if(!drafts.has(id))drafts.set(id,draft(v));errors.value={};sc.value='normal'}
function deploymentLink(dep:Dep,view:'send'|'trace',id?:string){if(dep.mode!=='local-backend'||!dep.origin)return;const u=new URL('/',dep.origin);const frag=new URLSearchParams({view,deployment:dep.id});if(id)frag.set('id',id);u.hash=frag.toString();return u.href}
function preferred(channel?:Channel){const candidates=defs.value.filter(x=>!channel||x.channel===channel);return candidates.find(x=>x.origin===origin)||candidates[0]}
function setCh(c:Channel){const first=preferred(c);if(first)setDep(first.id)}
function openChannel(dep:Dep){
 if(busy.value){notify('请等待当前提交完成。');return}
 setDep(dep.id);go('send')
}
function composeTemplate(template:Template){
 const dep=preferred(template.channel)
 if(!dep){notify('此渠道尚未配置部署，请先检查渠道配置。');return}
 if(busy.value){notify('请等待当前提交完成。');return}
 setDep(dep.id)
 drafts.set(dep.id,{...draft(dep),targetAlias:'',templateId:template.templateId,messageType:template.messageType,
  subject:template.subject,body:template.channel==='EMAIL'?template.content:'',
  text:template.channel==='FEISHU'?template.content:''})
 results.delete(dep.id)
 go('send')
}
function resetQuery(){qToken.value++;qResult.value=null;qError.value='';qBusy.value=false;qStamp.value=''}
function chooseQC(c:Channel){qUnbound.value=false;qChan.value=c;qDep.value=preferred(c)?.id||'';resetQuery();qOutage.value=false}
function example(){if(!f.value||d.value?.mode!=='fixture')return;Object.assign(f.value,d.value.channel==='EMAIL'?{receiver:'reader@example.test',subject:'本周阅读摘要',body:'本周的订阅内容已整理为一条摘要。\n这是一条仅用于本地夹具的示例。'}:{targetAlias:d.value.targetAliases[0],text:'订阅摘要已生成，请查阅本周阅读清单。'});errors.value={}}
async function copyID(){if(!f.value)return;try{await navigator.clipboard.writeText(f.value.messageId);notify('已复制消息 ID')}catch{document.querySelector<HTMLInputElement>('#messageId')?.select();notify('已选中 ID，请手动复制')}}
function readStored(){try{rows.value=loadRows(localStorage.getItem(storageKey));storeWarning.value=''}catch{storeWarning.value='本机存储不可用。'}}
function sync(event:StorageEvent){if(event.key===storageKey||event.key===null)readStored()}
async function changeRows(mutate:(values:LogRow[])=>LogRow[]){
 const operation=()=>{try{
  const next=mutate(loadRows(localStorage.getItem(storageKey)));rows.value=next
  if(next.length)localStorage.setItem(storageKey,JSON.stringify(next));else localStorage.removeItem(storageKey)
  storeWarning.value=''
 }catch{rows.value=mutate(rows.value);storeWarning.value='浏览器拒绝本机存储，此页仅保留内存记录。'}}
 if(typeof navigator.locks?.request==='function'){let entered=false;try{await navigator.locks.request(storageKey,()=>{entered=true;operation()})}catch{if(!entered)operation()}}else operation()
}
function clearRows(){void changeRows(()=>[]);confirmClear.value=false}
function fmt(t:number|null){if(t===null)return '时间未提供';const dt=new Date(t);return Number.isNaN(dt.getTime())?'时间不可解析':dt.toLocaleString('zh-CN',{hour12:false})}
async function focusErr(k:string){await nextTick();document.getElementById(k)?.focus()}
const canSubmit=computed(()=>d.value&&sameDeployment(d.value,location.origin))
async function send(){
 const dep=d.value, val=f.value;if(!dep||!val||busy.value||!canSubmit.value)return
 const {data,errors:e}=makePayload(val,dep);errors.value=e
 if(!data){await focusErr(Object.keys(e)[0]);return}
 // Do not silently repeat a previous ID, including an ambiguous attempt.
 const seen=rows.value.some(r=>r.id===data.messageId&&r.deployment===deploymentRef(dep))||results.get(dep.id)?.id===data.messageId
 if(seen&&!window.confirm('此部署使用过这个消息 ID。建议先查询追踪。确定手动按原 ID 再次提交？'))return
 if(dep.mode==='local-backend'&&!window.confirm('这是本机后端而非模拟器。仅在获准真实外发后继续。是否提交？'))return
 busy.value=true;let answer:Feedback
 try{const r=dep.mode==='fixture'?fixture.send(dep,data,sc.value):await requestLocal(dep,dep.channel==='EMAIL'?'/send':'/send/feishu',data);answer=outcome(r.status,r.body,dep.channel)}catch{answer=outcome(0,null,dep.channel)}
 results.set(dep.id,{id:data.messageId,feedback:answer});await changeRows(values=>orderRows(values,{id:data.messageId,deployment:deploymentRef(dep),channel:dep.channel,time:Date.now(),status:answer.state}))
 if(answer.field&&dep.id===depId.value&&f.value&&JSON.stringify(data)===JSON.stringify(makePayload(f.value,dep).data)){errors.value={[answer.field]:'后端返回字段错误（400），请核对该值。'};await focusErr(answer.field)}
 busy.value=false
}
async function query(){
 const dep=qd.value;const id=qId.value.trim();if(qBusy.value||qUnbound.value||!dep||!sameDeployment(dep,location.origin))return
 resetQuery();if(!id){qError.value='请填写原消息 ID';return}
 const ticket=qToken.value;qBusy.value=true;qStamp.value=dep.id+' / '+id
 try{const r=dep.mode==='fixture'?fixture.query(dep,id,qOutage.value):await requestLocal(dep,'/local/trace/query',{messageId:id});if(ticket!==qToken.value)return
 if(r.status!==200)throw Error('追踪服务不可用（HTTP '+r.status+'）')
 qResult.value=parseTrace(r.body)
 }catch(err){if(ticket===qToken.value)qError.value=err instanceof Error&&/追踪|尝试|记录节点/.test(err.message)?err.message:'追踪服务不可用或请求超时；无法判断消息状态。'}
 finally{if(ticket===qToken.value)qBusy.value=false}
}
function openTrace(id:string,depRef:string,ch:Channel){go('trace');resetQuery();qChan.value=ch;qId.value=id;qOutage.value=false
 const match=defs.value.find(x=>x.channel===ch&&deploymentRef(x)===depRef)
 qDep.value=match?.id||'';qUnbound.value=!match
 if(!match){qError.value='无法确认原部署（旧记录或部署已变更）。未查询其他实例。';return}
 void query()
}
const groups=computed(()=>{const m=new Map<string,NonNullable<typeof qResult.value>['attempts']>();for(const a of qResult.value?.attempts||[]){const key=kindName(a.kind);m.set(key,[...(m.get(key)||[]),a])}return Array.from(m.entries())})
function summary(a:Trace['attempts'][number]){return qd.value?attemptSummary(a,qd.value):{label:displayStage(a.lastObserved),tone:''}}
function kindName(s:string){return ({API:'API 请求',API_REQUEST:'API 请求',CONSUME:'消费尝试',CONSUMER:'消费尝试',CONSUMER_ATTEMPT:'消费尝试'} as Record<string,string>)[s]||s||'未知尝试'}
onMounted(async()=>{
 readStored();window.addEventListener('storage',sync)
 try{const r=await fetch('./deployments.json',{cache:'no-store',credentials:'omit',mode:'same-origin',redirect:'error'});if(!r.ok)throw Error('无法读取部署配置');defs.value=readConfig(await r.json());const initial=preferred()!;setDep(initial.id);chooseQC(initial.channel)
 const frag=new URLSearchParams(window.location.hash.slice(1));const choice=defs.value.find(v=>v.id===frag.get('deployment')&&v.mode==='local-backend'&&v.origin===origin)
 if(choice){setDep(choice.id);if(frag.get('view')==='trace'){go('trace');chooseQC(choice.channel);qDep.value=choice.id;qId.value=frag.get('id')||''}else go('send')}
 }
 catch{fatal.value='部署配置不可用，已停用发送和查询。请检查 deployments.json；不会回退到模拟成功。'}finally{loading.value=false}
})
onUnmounted(()=>{window.removeEventListener('storage',sync)})
</script>

<template>
<div class="shell">
 <a href="#main" class="skip">跳到主内容</a>
 <aside :class="{open:menu}">
  <div class="brand"><div class="logo"><svg width="27" height="27" viewBox="0 0 30 30" fill="none" aria-hidden="true"><path d="M5 6a19 19 0 0 1 19 19M5 13a12 12 0 0 1 12 12" stroke="currentColor" stroke-width="3.3" stroke-linecap="round"/><circle cx="6" cy="24" r="2.4" fill="currentColor"/></svg></div><span>RSS-Austin</span></div>
  <nav aria-label="主导航"><div v-for="group in navGroups" :key="group" class="nav-group"><div class="nav-cap">{{group}}</div><button v-for="p in pages.filter(x=>x.group===group)" :key="p.id" :aria-current="p.id===page?'page':undefined" :class="{active:p.id===page}" @click="navigate(p.id)"><Icon :name="p.icon"/>{{p.label}}</button></div></nav>
  <div class="rail-note"><span class="tiny-square"></span><div><strong>本地工作区</strong><small>LOCAL WORKSPACE</small></div></div>
 </aside>
 <div v-if="menu" class="scrim" @click="menu=false"></div>
 <div class="main-wrap"><header><div class="crumb"><button class="mobile-icon" aria-label="切换导航" @click="menu=!menu"><Icon name="menu"/></button><span>工作台</span><b>/</b>{{pageInfo.label}}</div><span class="pill" :class="{amber:(page==='trace'?qd:d)?.mode==='local-backend'}"><i></i>{{isManagement?'本机管理台':loading?'读取配置':fatal?'配置不可用':(page==='trace'?qd:d)?.mode==='fixture'?'离线夹具 · 无外发':'本机部署'}}</span></header>
 <main id="main"><div class="hero"><h1>{{pageInfo.label}}</h1></div>
 <div v-if="page==='templates'&&draftsView" class="stack">
  <div class="drafts-banner"><button class="outline" @click="draftsView=false">返回服务端模板</button><span>本机草稿仅存本浏览器，不是服务端模板。</span></div><TemplateLibrary @compose="composeTemplate"/>
 </div>
 <ManagedTemplates v-if="page==='templates'&&!draftsView" @trace="traceTemplate" @drafts="draftsView=true"/>
 <RecoveryDesk v-if="page==='recovery'"/>
 <AccountManager v-if="page==='accounts'"/>
 <FeedCollection v-if="page==='feeds'"/>
 <SubscriptionDesk v-if="page==='subscriptions'||page==='deliveries'" :key="page" :section="page==='subscriptions'?'subscriptions':'deliveries'" />
 <ManagementTrace v-if="page==='templateTrace'" :key="traceFocus" scope="template" :initial-id="templateIdTrace"/>
 <ManagementTrace v-if="page==='userTrace'" scope="user"/>
 <ManagementTrace v-if="page==='smsTrace'" scope="sms"/>
 <section v-if="page==='materials'" class="card"><div class="card-head"><h2>素材管理</h2><span class="tag quiet">未接入</span></div><div class="empty"><Icon name="box" :size="28"/><strong>当前版本不提供独立素材库</strong><p>定时任务的 CSV 名单在对应模板详情中上传，不会出现在共享素材库。</p></div></section>
 <div v-if="fatal" class="alert warn">{{fatal}}</div><p v-if="loading" role="status">正在读取本地配置…</p>
 <div v-if="storeWarning" class="alert warn">{{storeWarning}}</div>
 <div v-if="page==='send'&&d&&f" class="layout">
  <section class="card"><div class="card-head"><div><div class="eyebrow">01 &nbsp; COMPOSE</div><h2>消息编辑</h2></div><button v-if="d.mode==='fixture'" class="text-btn" @click="example">填入示例</button></div>
  <form novalidate @submit.prevent="send">
   <fieldset class="plainset" :disabled="busy"><legend>消息渠道</legend><div class="seg">
    <button v-for="ch in channels" :key="ch" type="button" :disabled="!defs.some(x=>x.channel===ch)" :aria-pressed="d.channel===ch" :class="{selected:d.channel===ch}" @click="setCh(ch)"><Icon :name="ch==='EMAIL'?'mail':'feishu'"/>{{nameOf(ch)}}</button>
   </div></fieldset>
   <div class="row"><Field label="部署" for-id="deployment"><select id="deployment" :value="depId" :disabled="busy" @change="setDep(($event.target as HTMLSelectElement).value)"><option v-for="dd in defs.filter(x=>x.channel===d!.channel)" :key="dd.id" :value="dd.id">{{dd.label}} ({{dd.id}})</option></select></Field>
    <Field label="消息类型" for-id="messageType"><select id="messageType" v-model="f.messageType"><option value="REALTIME">实时提醒 · REALTIME</option><option value="SUMMARY">订阅摘要 · SUMMARY</option></select></Field></div>
   <div class="row idrow"><Field label="消息 ID" for-id="messageId" :error="errors.messageId"><div class="input-tools"><input id="messageId" v-model="f.messageId" class="mono" autocomplete="off" spellcheck="false" :aria-invalid="!!errors.messageId"><button type="button" title="生成新 ID" aria-label="生成新 ID" @click="f.messageId=newID()"><Icon name="refresh" :size="16"/></button><button type="button" title="复制 ID" aria-label="复制 ID" @click="copyID"><Icon name="copy" :size="16"/></button></div></Field>
   <Field label="模板 ID" for-id="templateId" :error="errors.templateId"><input id="templateId" v-model="f.templateId" inputmode="numeric" :aria-invalid="!!errors.templateId"></Field></div>
   <template v-if="d.channel==='EMAIL'">
    <Field label="收件邮箱" for-id="receiver" :error="errors.receiver"><input id="receiver" v-model="f.receiver" type="email" placeholder="reader@example.test" autocomplete="off" :aria-invalid="!!errors.receiver"></Field>
    <Field label="主题" for-id="subject" :error="errors.subject"><input id="subject" v-model="f.subject" placeholder="输入邮件主题" :aria-invalid="!!errors.subject"></Field>
    <Field label="正文" for-id="body" :error="errors.body"><textarea id="body" v-model="f.body" rows="3" placeholder="输入邮件正文…" :aria-invalid="!!errors.body"></textarea></Field>
   </template><template v-else>
    <Field label="目标群别名" for-id="targetAlias" :error="errors.targetAlias"><select id="targetAlias" v-model="f.targetAlias" :aria-invalid="!!errors.targetAlias"><option disabled value="">{{d.targetAliases.length?'请选择群别名':'尚未配置群别名'}}</option><option v-for="a in d.targetAliases" :key="a">{{a}}</option></select></Field>
    <Field label="消息文本" for-id="text" :error="errors.text"><textarea id="text" v-model="f.text" rows="5" placeholder="输入要发给群机器人的文本…" :aria-invalid="!!errors.text"></textarea></Field>
   </template>
   <div class="foot-tools"><button class="primary" :disabled="busy||!canSubmit" type="submit"><Icon name="send" :size="16"/>{{busy?'提交中…':d.mode==='fixture'?'提交到夹具':'提交到本机后端'}}</button><label v-if="d.mode==='fixture'" class="fixture-select">夹具场景<select v-model="sc" aria-label="发送夹具场景"><option v-for="(v,k) in scenarios" :key="k" :value="k">{{v}}</option></select></label></div>
   <p v-if="!canSubmit" class="inline-warn">当前页面不属于所选部署。<a :href="deploymentLink(d,'send')" target="_blank" rel="noopener noreferrer">打开 {{d.origin}} 的发送页</a>（不携带草稿内容）。未发出请求。</p>
  </form></section>
  <div class="stack"><section class="card"><div class="card-head"><div><div class="eyebrow">02 &nbsp; PREVIEW</div><h2>草稿预览</h2></div><Icon name="eye"/></div>
   <div class="preview"><div class="preview-label"><Icon :name="d.channel==='EMAIL'?'mail':'feishu'" :size="16"/>{{nameOf(d.channel)}}<span>草稿</span></div>
    <p class="address">{{d.channel==='EMAIL'?(f.receiver||'尚未填写收件邮箱'):(f.targetAlias||'尚未选择群别名')}}</p><h3>{{d.channel==='EMAIL'?(f.subject||'邮件主题'):'机器人文本消息'}}</h3><p class="preserve">{{(d.channel==='EMAIL'?f.body:f.text)||'输入内容后，预览会在这里同步更新。'}}</p>
   </div><p class="micro"><Icon name="info" :size="14"/>仅预览内容，不表示消息已提交或送达。</p></section>
   <section class="card" aria-live="polite"><div class="card-head"><div><div class="eyebrow">03 &nbsp; EVIDENCE</div><h2>提交反馈</h2></div><Icon name="trace"/></div>
    <div v-if="!feedback" class="empty compact"><Icon name="box" :size="27"/><strong>尚未提交</strong><p>提交后可按原消息 ID 查询追踪。</p></div>
    <div v-else class="receipt"><span class="chip" :class="feedback.feedback.state">{{feedback.feedback.title}}</span><p>{{feedback.feedback.note}}</p><code>{{feedback.id}}</code><button class="outline" @click="openTrace(feedback.id,deploymentRef(d),d.channel)">按原 ID 查询 <Icon name="arrow" :size="15"/></button></div>
   </section><div class="rail-tip"><Icon name="lock" :size="16"/>Webhook、签名密钥与 SMTP 授权码均留在服务端。</div>
  </div></div>

 <template v-if="page==='trace'&&!loading&&!fatal">
  <section class="card"><div class="card-head"><div><div class="eyebrow">01 &nbsp; LOOKUP</div><h2>查询条件</h2></div><Icon name="trace"/></div>
   <form class="queryform" @submit.prevent="query"><Field label="原发送渠道" for-id="qchannel"><select id="qchannel" :value="qChan" @change="chooseQC(($event.target as HTMLSelectElement).value as Channel)"><option v-for="c in channels" :key="c" :value="c">{{nameOf(c)}}</option></select></Field>
   <Field label="原部署" for-id="qdeploy"><select id="qdeploy" v-model="qDep" @change="qUnbound=false;resetQuery"><option v-if="qUnbound" value="" disabled>请手动选择原部署</option><option v-for="dd in defs.filter(v=>v.channel===qChan)" :key="dd.id" :value="dd.id">{{dd.id}}</option></select></Field>
   <Field label="原消息 ID" for-id="qid"><input id="qid" v-model="qId" class="mono" placeholder="粘贴原消息 ID" @input="resetQuery"></Field><button class="primary" :disabled="qBusy||qUnbound||!qd||!sameDeployment(qd,origin)"><Icon name="trace" :size="16"/>{{qBusy?'查询中…':'查询追踪'}}</button></form>
   <label v-if="qd?.mode==='fixture'" class="checkline"><input v-model="qOutage" type="checkbox" @change="resetQuery">模拟追踪服务不可用</label>
   <p v-if="qd&&!sameDeployment(qd,origin)" class="inline-warn">不同源：<a :href="deploymentLink(qd,'trace',qId.trim())" target="_blank" rel="noopener noreferrer">打开原部署 {{qd.origin}} 的追踪页</a>，再手动查询。</p>
  </section>
  <section class="card gap" aria-live="polite"><div class="card-head"><div><div class="eyebrow">02 &nbsp; OBSERVED EVENTS</div><h2>尝试与节点</h2></div><span v-if="qResult" class="tag">{{qResult.attempts.length}} 次尝试</span></div>
   <p v-if="qStamp" class="query-stamp mono">{{qStamp}}</p>
   <div v-if="qError" class="alert warn"><Icon name="info"/><div><strong>{{qError}}</strong><small>未据此判定消息成功或失败。</small></div></div>
   <div v-else-if="!qResult" class="empty"><Icon name="trace" :size="30"/><strong>{{qBusy?'正在查询…':'等待查询'}}</strong><p>选择原部署并输入发送时使用的消息 ID。</p></div>
   <div v-else-if="!qResult.attempts.length" class="empty"><Icon name="list" :size="30"/><strong>{{qResult.evidence==='NO_VISIBLE_RECORDS'?'暂未观察到记录':'响应未包含尝试节点'}}</strong><p>{{qResult.evidence}} · 不是发送失败的证明。</p></div>
   <div v-else><div class="micro">证据：{{qResult.evidence}} · 每次请求或消费尝试独立展示，不按消息 ID 合并。</div>
    <div v-for="[kind,group] in groups" :key="kind"><h3 class="group-heading">{{kind}} <span>{{group.length}}</span></h3>
    <article v-for="(a,j) in group" :key="j" class="attempt"><div class="attempt-head"><span class="num">{{String(j+1).padStart(2,'0')}}</span><div><strong>{{kindName(a.kind)}}</strong><small class="mono">{{a.attemptId||'尝试 ID 未提供'}} · {{a.channel||'渠道未提供'}}</small></div><span class="stage chip" :class="summary(a).tone">{{summary(a).label}}</span></div>
     <p v-if="summary(a).warning" class="inline-warn">{{summary(a).warning}}</p>
     <p v-if="a.conflictingStages.length" class="inline-warn">阶段冲突：{{a.conflictingStages.join('、')}}；不推断最终状态。</p>
     <div v-for="(n,k) in a.nodes" :key="k" class="node"><i></i><div><strong>{{summary(a).warning?(n.stage+'/'+n.status):displayEvent(n.stage,n.status)}}</strong> <code>{{n.stage}}</code><small>事件 {{n.eventId||'—'}} · 序号 {{n.sequence||'—'}} · {{n.status||'—'}}</small></div><time>{{fmt(n.occurredAtMs)}}</time></div>
     <p v-if="!a.nodes.length" class="micro">该尝试未返回节点。</p>
    </article></div><p class="micro">SMTP / 飞书 / Mock 受理分别不代表邮箱收件、群成员已读或真实送达。</p>
   </div></section>
 </template>

 <section v-if="page==='history'" class="card"><div class="card-head"><div><div class="eyebrow">01 &nbsp; BROWSER ONLY</div><h2>提交索引 <span class="count">{{rows.length}}</span></h2></div><button :disabled="!rows.length" class="outline" @click="confirmClear=true"><Icon name="trash" :size="15"/>清除记录</button></div>
  <div v-if="confirmClear" class="confirm"><span>仅清除此浏览器的记录，不删除服务端事件。</span><button class="outline" @click="confirmClear=false">取消</button><button class="primary" @click="clearRows">确认清除</button></div>
  <div v-if="!rows.length" class="empty"><Icon name="history" :size="30"/><strong>没有本机提交记录</strong><p>此处不会预置示例数据。</p></div>
  <template v-else><div class="filter-bar history-filter">
   <Field label="消息 ID" for-id="history-search"><input id="history-search" v-model="historyId" placeholder="搜索消息 ID"></Field>
   <Field label="渠道" for-id="history-channel"><select id="history-channel" v-model="historyChannel"><option value="">全部渠道</option><option v-for="c in channels" :key="c" :value="c">{{nameOf(c)}}</option></select></Field>
   <Field label="提交状态" for-id="history-status"><select id="history-status" v-model="historyStatus"><option value="">全部状态</option><option v-for="(label,state) in labels" :key="state" :value="state">{{label}}</option></select></Field>
  </div>
  <div v-if="!filteredRows.length" class="empty">没有匹配的本机记录</div>
  <div v-else class="scroll-table"><table><thead><tr><th>消息 ID / 提交时间</th><th>渠道</th><th>原部署</th><th>提交反馈</th><th>操作</th></tr></thead><tbody><tr v-for="(r,j) in filteredRows" :key="j"><td><code>{{r.id}}</code><small>{{fmt(r.time)}}</small></td><td>{{nameOf(r.channel)}}</td><td><code>{{deploymentName(r.deployment)}}</code></td><td><span class="chip" :class="r.status">{{labels[r.status]}}</span></td><td><button class="text-btn" @click="openTrace(r.id,r.deployment,r.channel)">查看追踪 →</button></td></tr></tbody></table></div></template>
  <p class="micro"><Icon name="lock" :size="14"/>最多 200 条。只保存 ID、渠道、部署、时间与提交状态；不要将地址或凭据写入 ID。</p>
 </section>
 <div v-if="page==='channels'" class="layout"><section class="card"><div class="card-head"><div><div class="eyebrow">01 &nbsp; CHANNEL REGISTRY</div><h2>部署与渠道</h2></div><Icon name="channels"/></div>
  <div v-for="dd in defs" :key="dd.id" class="registry"><div class="ico-box"><Icon :name="dd.channel==='EMAIL'?'mail':'feishu'"/></div><div><strong>{{nameOf(dd.channel)}}</strong><small>{{dd.label}} · {{dd.id}}</small><small v-if="dd.channel==='FEISHU'">批准别名：{{dd.targetAliases.join('、')||'无'}}</small><small v-if="dd.origin">{{dd.origin}}</small></div><span class="tag">{{dd.mode==='fixture'?'离线夹具':'本机部署'}}</span><button class="text-btn" @click="openChannel(dd)">进入发送</button></div>
  <div v-for="future in ['钉钉','企业微信','短信']" :key="future" class="registry future"><div class="ico-box"><Icon name="box"/></div><div><strong>{{future}}</strong><small>暂无发送接口</small></div><span class="tag quiet">未启用</span></div>
 </section><section class="card runbook"><div class="eyebrow">02 &nbsp; RUNBOOK</div><h2>离线联调</h2><h3>01　准备夹具</h3><p>默认部署不外发；在发送页填入示例，选择要验证的夹具场景。</p><h3>02　配置别名</h3><p>运行者在 <code>public/deployments.json</code> 中填写批准的非秘密别名。没有群发现或凭据编辑入口。</p><h3>03　核对证据</h3><p>202 仅表示 Kafka 已受理。用原 ID 在原部署查询；超时不自动重试。</p><h3>04　本机接入</h3><p>真实 QQ 和飞书需独立实例。先核对 runbook 和控制器，仅使用经过授权的回环同源部署。</p><p class="micro">渠道凭据只在服务端配置；此页不提供凭据读取或修改。</p></section>
 </div>
 <footer><span>RSS-Austin</span> / 本地消息推送管理台 <span class="foot-ver">CONSOLE &nbsp; V1.0</span></footer>
 </main></div><div v-if="hint" class="toast" role="status">{{hint}}</div>
</div>
</template>
