<script setup lang="ts">
import {computed,onMounted,ref} from 'vue'
import Field from './Field.vue'
import Icon from './Icon.vue'
import {asList,categoryLabel,channelLabel,itemId,manage,ManagementError,messageOf,qstr,shieldLabel,stamp,variableNames} from './manage'
import type {Account,Audience,Id,Job,ManagedTemplate,TemplateInput,TestResult} from './manage'
const emit=defineEmits<{trace:[id:Id],drafts:[]}>()
const rows=ref<ManagedTemplate[]>([]),accounts=ref<Account[]>([]),selected=ref<Set<string>>(new Set())
const filter=ref(''),status=ref(''),q=ref(''),available=ref(false),loading=ref(false),busy=ref(false),error=ref(''),alertField=ref(''),note=ref('')
let loadSeq=0
type Editor=TemplateInput&{id?:Id;cron:string}
const editing=ref<Editor|null>(null),current=ref<ManagedTemplate|null>(null),audience=ref<Audience|null>(null),file=ref<File|null>(null),job=ref<Job|null>(null),jobError=ref(''),audienceError=ref('')
const test=ref<{item:ManagedTemplate;receiver:string;vars:Record<string,string>;result?:TestResult;unknown?:boolean}|null>(null)
const shown=computed(()=>rows.value.filter(t=>(!filter.value||t.channel===filter.value)&&(!status.value||t.status===status.value)))
const options=computed(()=>accounts.value.filter(a=>a.channel===editing.value?.channel))
const variables=computed(()=>editing.value?variableNames(editing.value.subject,editing.value.body):current.value?variableNames(current.value.subject,current.value.body):[])
const selectedCount=computed(()=>shown.value.filter(x=>selected.value.has(String(x.id))).length)
const allSelected=computed(()=>shown.value.length>0&&selectedCount.value===shown.value.length)
const tmplStatus=(s:string)=>s==='RECALLED'?'已撤回':s==='ACTIVE'?'有效':s||'—'
const kind=(m:string)=>m==='SCHEDULED'?'定时':'实时'
const path=(id:Id)=>'/templates/'+itemId(id)
const fmtJob=(v:unknown)=>{if(v===0||v==='0'||v===null||v===undefined)return '未提供';return stamp(v)}
const errorFor=(field:string)=>alertField.value===field?error.value:undefined
function clean(){error.value='';alertField.value='';note.value=''}
function handle(e:unknown){error.value=messageOf(e);alertField.value=e instanceof ManagementError?e.field||'':''}
function toggle(id:Id,value:boolean){const s=new Set(selected.value);if(value)s.add(String(id));else s.delete(String(id));selected.value=s}
function selectAll(value:boolean){const s=new Set(selected.value);for(const x of shown.value)value?s.add(String(x.id)):s.delete(String(x.id));selected.value=s}
function resetSelection(){selected.value=new Set()}
async function load(){
 const seq=++loadSeq;loading.value=true;error.value='';try{const data=asList<ManagedTemplate>(await manage('/templates'+qstr({q:q.value.trim()})));if(seq!==loadSeq)return;rows.value=data;available.value=true;resetSelection()}
 catch(e){if(seq===loadSeq){handle(e);rows.value=[];available.value=false}}finally{if(seq===loadSeq)loading.value=false}
}
async function loadAccounts(){accounts.value=asList<Account>(await manage('/accounts'))}
async function editor(item?:ManagedTemplate){
 if(busy.value)return;busy.value=true;clean()
 try{
  await loadAccounts()
  const live=item?await manage<ManagedTemplate>(path(item.id)):null
  if(live){const schedule=live.mode==='SCHEDULED'?await manage<Job>(path(live.id)+'/schedule'):null;editing.value={...live,cron:schedule?.cron||live.cron||''}}
  else {const ch=filter.value||accounts.value[0]?.channel||'EMAIL';editing.value={name:'',owner:'',receiverType:ch==='EMAIL'?'EMAIL':'ALIAS',category:'NOTICE',shield:'NONE',mode:'REALTIME',channel:ch,accountId:accounts.value.find(a=>a.channel===ch)?.id||'',subject:'',body:'',cron:''}}
  current.value=null
 }catch(e){handle(e)}finally{busy.value=false}
}
function channelChanged(){const e=editing.value;if(!e)return;e.receiverType=e.channel==='EMAIL'?'EMAIL':'ALIAS';e.accountId=accounts.value.find(a=>a.channel===e.channel)?.id||''}
async function save(){
 const d=editing.value;if(!d||busy.value)return;clean()
 if(!d.accountId){error.value='请选择同渠道的服务端账号，或先在账号管理创建。';alertField.value='accountId';return}
 busy.value=true
 try{
  const {name,owner,receiverType,category,shield,mode,channel,accountId,subject,body}=d
  const saved=await manage<ManagedTemplate>(d.id?path(d.id):'/templates',d.id?'PUT':'POST',{name,owner,receiverType,category,shield,mode,channel,accountId,subject:channel==='EMAIL'?subject:'',body,cron:mode==='SCHEDULED'?d.cron.trim():null})
  editing.value=null;note.value='模板已保存。';await load()
  if(saved?.id&&saved.mode==='SCHEDULED')await showDetails(saved.id,false)
 }catch(e){handle(e)}finally{busy.value=false}
}
async function showDetails(id:Id,lock=true){
 if(lock&&busy.value)return;if(lock){busy.value=true;clean()}
 current.value=null;job.value=null;jobError.value='';audienceError.value='';audience.value=null;file.value=null
 try{
  const detail=await manage<ManagedTemplate>(path(id));current.value=detail
  if(detail.mode==='SCHEDULED'){
   const j=manage<Job>(path(id)+'/schedule').then(x=>{job.value=x}).catch(e=>{jobError.value=messageOf(e)})
   const a=manage<Audience>(path(id)+'/audience').then(x=>{audience.value=x}).catch(e=>{if(!(e instanceof ManagementError&&e.status===404))audienceError.value=messageOf(e)})
   await Promise.all([a,j])
  }
 }catch(e){handle(e)}finally{if(lock)busy.value=false}
}
async function command(x:ManagedTemplate,operation:'copy'|'delete'|'start'|'stop'|'trigger'|'recall'){
 if(busy.value)return
 const prompts={copy:'',delete:'删除此模板？历史发送记录不受影响。',start:'启用定时任务？之后任务可按 Cron 提交，请先核对 CSV 和目标。',stop:'停止后续定时任务？已发送或进行中的消息不会撤回。',trigger:'立即触发一次 XXL-JOB？配置允许时可能向 CSV 中的真实目标发送。',recall:'撤回模板将阻止后续发送；不能撤回已经送达的消息。确定继续？'}
 if(prompts[operation]&&!window.confirm(prompts[operation]))return
 clean();busy.value=true
 try{
  const result=await manage<unknown>(path(x.id)+(operation==='delete'?'':'/'+operation),operation==='delete'?'DELETE':'POST')
  if(operation==='delete')current.value=null
  await load()
  note.value=({copy:'已创建模板副本。',delete:'模板已删除。',start:'XXL-JOB 已确认启动。',stop:'XXL-JOB 已确认停止。',trigger:'XXL-JOB 已接受触发请求；不表示消息已发送。',recall:'模板已撤回未来发送，不影响已发消息。'})[operation]
  if(current.value&&operation!=='copy')await showDetails(x.id,false)
  if(operation==='copy'&&result&&typeof result==='object'&&'id' in result&&typeof result.id==='number')await showDetails(result.id,false)
 }catch(e){handle(e)}finally{busy.value=false}
}
async function batch(){
 const ids=shown.value.filter(t=>selected.value.has(String(t.id))).map(t=>t.id);if(!ids.length||busy.value||!window.confirm('删除选中的 '+ids.length+' 条模板？历史发送记录不受影响。'))return
 busy.value=true;clean();try{await manage('/templates/batch-delete','POST',{ids});await load();note.value='选中模板已删除。'}catch(e){await load();handle(e);note.value='批量操作未完整确认；列表已重新读取，请检查剩余项。'}finally{busy.value=false}
}
function testDialog(item:ManagedTemplate){clean();test.value={item,receiver:'',vars:Object.fromEntries(variableNames(item.subject,item.body).map(v=>[v,'']))}}
async function sendTest(){
 const t=test.value;if(!t||busy.value||!t.receiver.trim())return
 if(!window.confirm('这是向指定目标提交真实试发的请求，不是草稿。请确认已获授权；超时先按返回状态核查，不要直接重试。'))return
 busy.value=true;clean();t.result=undefined;t.unknown=false
 try{t.result=await manage<TestResult>(path(t.item.id)+'/test','POST',{receiver:t.receiver.trim(),variables:t.vars})}catch(e){handle(e);if(e instanceof ManagementError){t.result=e.dispatch;t.unknown=e.status===0||e.status===502||e.status===504||e.dispatch?.status==='UNKNOWN'}}finally{busy.value=false}
}
async function upload(){
 const x=current.value,f=file.value;if(!x||!f||busy.value)return
 clean();audienceError.value='';busy.value=true
 try{const form=new FormData();form.set('file',f);audience.value=await manage<Audience>(path(x.id)+'/audience','POST',form);file.value=null;note.value='名单已由后端校验并保存。'}catch(e){audienceError.value=messageOf(e)}finally{busy.value=false}
}
function close(){editing.value=null;current.value=null;test.value=null;clean()}
onMounted(()=>void load())
</script>
<template>
<section v-if="editing" class="card management-page">
 <div class="card-head"><div><div class="eyebrow">TEMPLATE / CONFIGURATION</div><h2>{{editing.id?'编辑模板':'新建模板'}}</h2></div><button class="outline" :disabled="busy" @click="close">返回列表</button></div>
 <form class="admin-form" @submit.prevent="save">
  <div class="row"><Field label="模板名称" for-id="mt-name" :error="errorFor('name')"><input id="mt-name" v-model="editing.name" required maxlength="96"></Field>
  <Field label="业务负责人" for-id="mt-owner" :error="errorFor('owner')"><input id="mt-owner" v-model="editing.owner" maxlength="96"></Field></div>
  <div class="row"><Field label="消息分类" for-id="mt-category"><select id="mt-category" v-model="editing.category"><option value="NOTICE">通知</option><option value="MARKETING">营销</option><option value="OTP">验证码</option></select></Field>
  <Field label="夜间屏蔽规则" for-id="mt-shield"><select id="mt-shield" v-model="editing.shield"><option value="NONE">不处理</option><option value="BLOCK">夜间拦截</option><option value="DEFER">延至 09:00</option></select></Field></div>
  <div class="row"><Field label="消息渠道" for-id="mt-channel" :error="errorFor('channel')"><select id="mt-channel" v-model="editing.channel" @change="channelChanged"><option value="EMAIL">QQ 邮箱</option><option value="FEISHU">飞书机器人</option></select></Field>
  <Field label="接收者 ID 类型" for-id="mt-receiver"><input id="mt-receiver" :value="editing.receiverType==='EMAIL'?'邮箱地址（EMAIL）':'群别名（ALIAS）'" readonly></Field></div>
  <div class="row"><Field label="发送账号" for-id="mt-account" :error="errorFor('accountId')"><select id="mt-account" v-model="editing.accountId" required><option value="">请选择该渠道账号</option><option v-for="a in options" :key="a.id" :value="a.id">{{a.name}} · {{a.configRef}}</option></select></Field>
  <Field label="发送方式" for-id="mt-mode"><select id="mt-mode" v-model="editing.mode"><option value="REALTIME">实时</option><option value="SCHEDULED">定时（XXL-JOB）</option></select></Field></div>
  <Field v-if="editing.mode==='SCHEDULED'" label="XXL-JOB Cron" for-id="mt-cron" :error="errorFor('cron')"><input id="mt-cron" v-model="editing.cron" placeholder="0 0 9 * * ?  或  0（仅手动触发）" required><small class="micro">按 XXL-JOB Admin 的时区调度。输入 0 仅允许手动触发，不会自动执行；保存后先上传 CSV。</small></Field>
  <Field v-if="editing.channel==='EMAIL'" label="邮件标题" for-id="mt-subject" :error="errorFor('subject')"><input id="mt-subject" v-model="editing.subject" required maxlength="250"></Field>
  <Field label="消息正文" for-id="mt-body" :error="errorFor('body')"><textarea id="mt-body" v-model="editing.body" rows="6" required maxlength="8000" placeholder="例如：你好，{$name}。你订阅的内容有更新。"></textarea></Field>
  <p class="manage-sub">变量格式为 <code>{$name}</code>。<span v-if="variables.length">已识别：<code>{{variables.join('、')}}</code></span></p>
  <p v-if="error" class="alert warn" role="alert">{{error}}</p><div class="table-actions"><button class="primary" type="submit" :disabled="busy">{{busy?'保存中…':'保存模板'}}</button><button class="outline" type="button" :disabled="busy" @click="close">取消</button></div>
 </form>
</section>

<div v-else-if="current" class="stack">
 <section class="card management-page"><div class="card-head"><div><div class="eyebrow">TEMPLATE / DETAIL</div><h2>{{current.name}} <span class="tag">{{tmplStatus(current.status)}}</span></h2></div><button class="outline" :disabled="busy" @click="close">返回列表</button></div>
  <dl class="detail-grid"><div><dt>模板 ID</dt><dd><code>{{current.id}}</code></dd></div><div><dt>负责人</dt><dd>{{current.owner}}</dd></div><div><dt>消息渠道 / 账号</dt><dd>{{channelLabel(current.channel)}} · {{current.accountId}}</dd></div><div><dt>发送方式</dt><dd>{{kind(current.mode)}}</dd></div><div><dt>消息分类 / 夜间规则</dt><dd>{{categoryLabel(current.category)}} / {{shieldLabel(current.shield)}}</dd></div><div><dt>接收者类型</dt><dd>{{current.receiverType}}</dd></div></dl>
  <div class="preview"><p v-if="current.subject"><strong>{{current.subject}}</strong></p><p class="preserve">{{current.body}}</p></div>
  <div class="table-actions detail-tools"><button class="outline" :disabled="busy||current.status==='RECALLED'" @click="editor(current)">编辑模板</button><button class="outline" :disabled="busy" @click="command(current,'copy')">复制</button><button class="outline" :disabled="busy||current.status==='RECALLED'" @click="testDialog(current)">试发</button><button class="outline" @click="emit('trace',current.id)">追踪</button><button class="text-btn danger" :disabled="busy||current.status==='RECALLED'" @click="command(current,'recall')">撤回</button></div>
  <p v-if="note" class="ok-note" role="status">{{note}}</p><p v-if="error&&!test" class="alert warn" role="alert">{{error}}</p>
 </section>

 <section v-if="current.mode==='SCHEDULED'" class="card management-page">
  <div class="card-head"><div><div class="eyebrow">XXL-JOB / SCHEDULE</div><h2>定时任务</h2></div><button class="outline" :disabled="busy" @click="showDetails(current.id)">刷新任务状态</button></div>
  <dl class="detail-grid"><div><dt>任务 ID</dt><dd><code>{{job?.id??current.xxlJobId??'未绑定'}}</code></dd></div><div><dt>Cron</dt><dd><code>{{job?.cron||current.cron||'未提供'}}</code></dd></div><div><dt>任务状态</dt><dd>{{job?.running===true?'Admin 确认已启动':job?.running===false?'Admin 确认已停止':'无法核实'}}</dd></div><div><dt>下次触发</dt><dd>{{fmtJob(job?.nextTriggerTime)}}</dd></div></dl>
  <p v-if="jobError" class="alert warn" role="alert">{{jobError}}</p>
  <div class="table-actions"><button class="outline" :disabled="busy||!job||job.running!==false||(job.cron||current.cron)==='0'||current.status==='RECALLED'||!audience?.rows" @click="command(current,'start')">启动任务</button><button class="outline" :disabled="busy||!job||job.running!==true" @click="command(current,'stop')">停止任务</button><button class="outline" :disabled="busy||!job||current.status==='RECALLED'||!audience?.rows" @click="command(current,'trigger')">立即触发</button></div>
  <p class="micro">管理员调度状态不代表渠道送达。Cron 为 0 时只能手动触发。停止或撤回不能取消已送达的消息。</p>
 </section>
 <section v-if="current.mode==='SCHEDULED'" class="card management-page">
  <div class="card-head"><div><div class="eyebrow">AUDIENCE / CSV</div><h2>发送名单</h2></div><Icon name="list"/></div>
  <p class="manage-sub">CSV 使用 UTF-8（最多 1 MiB、1,000 个接收者）。第一列为 <code>userId</code>，其余列使用模板变量名{{variables.length?'（'+variables.join('、')+'）':''}}。</p>
  <p v-if="audience?.filename" class="ok-note">已上传：{{audience.filename}} · {{audience.rows}} 行</p><p v-else class="micro">暂无清单。</p>
  <form class="admin-filter upload-form" @submit.prevent="upload"><Field label="选择 CSV" for-id="mt-csv"><input id="mt-csv" type="file" accept=".csv,text/csv" @change="file=($event.target as HTMLInputElement).files?.[0]||null"></Field><button class="primary" :disabled="busy||!file||current.status==='RECALLED'">上传名单</button></form>
  <p v-if="audienceError" class="alert warn" role="alert">{{audienceError}}</p>
 </section>
</div>

<section v-else class="card management-page">
 <div class="card-head"><div><div class="eyebrow">MESSAGING / TEMPLATES</div><h2>模板列表</h2></div><div class="table-actions"><button class="outline" @click="emit('drafts')">本机草稿</button><button class="primary" :disabled="!available||busy" @click="editor()"><span aria-hidden="true">＋</span> 新建模板</button></div></div>
 <form class="admin-filter" @submit.prevent="load"><Field label="关键字" for-id="mt-search"><input id="mt-search" v-model="q" placeholder="模板名称、负责人或 ID"></Field>
 <Field label="消息渠道" for-id="mt-filter"><select id="mt-filter" v-model="filter" @change="resetSelection"><option value="">全部渠道</option><option value="EMAIL">QQ 邮箱</option><option value="FEISHU">飞书</option></select></Field>
 <Field label="模板状态" for-id="mt-status"><select id="mt-status" v-model="status" @change="resetSelection"><option value="">全部状态</option><option value="ACTIVE">有效</option><option value="RECALLED">已撤回</option></select></Field><button class="outline" :disabled="loading">搜索</button></form>
 <div v-if="selectedCount" class="selection-line"><span>选中 {{selectedCount}} 项</span><button class="outline danger" :disabled="busy" @click="batch">批量删除</button></div>
 <p v-if="note" class="ok-note" role="status">{{note}}</p><p v-if="error&&!test" class="alert warn" role="alert">{{error}}</p>
 <div v-if="shown.length" class="scroll-table"><table><thead><tr><th><input aria-label="选择全部可见模板" type="checkbox" :checked="allSelected" @change="selectAll(($event.target as HTMLInputElement).checked)"></th><th>模板 / ID</th><th>负责人</th><th>渠道</th><th>发送方式</th><th>模板状态</th><th>操作</th></tr></thead><tbody><tr v-for="t in shown" :key="t.id">
 <td><input :aria-label="'选择 '+t.name" type="checkbox" :checked="selected.has(String(t.id))" @change="toggle(t.id,($event.target as HTMLInputElement).checked)"></td><td><strong>{{t.name}}</strong><small><code>#{{t.id}}</code></small></td><td>{{t.owner}}</td><td>{{channelLabel(t.channel)}}</td><td>{{kind(t.mode)}}</td><td><span class="tag" :class="{quiet:t.status==='RECALLED'}">{{tmplStatus(t.status)}}</span></td>
 <td><div class="table-actions list-controls"><button class="text-btn" :disabled="busy" @click="showDetails(t.id)">详情</button><button class="text-btn" :disabled="busy||t.status==='RECALLED'" @click="editor(t)">编辑</button><button class="text-btn" :disabled="busy" @click="command(t,'copy')">复制</button><button class="text-btn" :disabled="busy||t.status==='RECALLED'" @click="testDialog(t)">试发</button><button v-if="t.mode==='SCHEDULED'" class="text-btn" :disabled="busy" @click="command(t,'stop')">停止</button><button class="text-btn" :disabled="busy||t.status==='RECALLED'" @click="command(t,'recall')">撤回</button><button class="text-btn danger" :disabled="busy" @click="command(t,'delete')">删除</button></div></td></tr></tbody></table></div>
 <div v-else class="empty"><Icon name="list" :size="28"/><strong>{{loading?'读取中…':available?'没有匹配的模板':'模板服务暂不可用'}}</strong><p>{{available?'可新建模板或调整搜索条件。':'请确认本机管理 API 已启动；不会用本机草稿或演示数据代替。'}}</p></div>
</section>

<div v-if="test" class="admin-overlay" @keydown.esc="!busy&&(test=null)">
 <section class="card admin-dialog" role="dialog" aria-modal="true" aria-labelledby="test-title">
 <div class="card-head"><div><div class="eyebrow">TEMPLATE / TEST DISPATCH</div><h2 id="test-title">试发 · {{test.item.name}}</h2></div><button class="outline" :disabled="busy" @click="test=null;clean()">关闭</button></div>
 <form @submit.prevent="sendTest"><Field :label="test.item.channel==='EMAIL'?'收件邮箱':'已批准的群别名'" for-id="mt-test-receiver"><input id="mt-test-receiver" v-model="test.receiver" :type="test.item.channel==='EMAIL'?'email':'text'" required autocomplete="off"></Field>
  <Field v-for="k in Object.keys(test.vars)" :key="k" :label="'变量 '+k" :for-id="'mt-var-'+k"><input :id="'mt-var-'+k" v-model="test.vars[k]" required autocomplete="off"></Field>
  <p v-if="test.result" class="ok-note" role="status"><strong>{{test.result.status==='KAFKA_ACCEPTED'?'Kafka 已受理（未确认送达）':test.result.status||'状态未提供'}}</strong> <code>{{test.result.messageId}}</code><span v-if="test.result.detail"> · {{test.result.detail}}</span></p>
  <p v-if="error" class="alert warn" role="alert">{{error}}</p><p v-if="test.unknown" class="inline-warn">结果不明，未自动重试。先按后端记录核对。</p>
  <button class="primary" type="submit" :disabled="busy||test.unknown||!!test.result">{{busy?'等待受理…':'确认提交试发'}}</button>
 </form></section>
</div>
</template>
