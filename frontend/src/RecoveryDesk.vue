<script setup lang="ts">
import {onBeforeUnmount,onMounted,ref} from 'vue'
import {asList,manage,messageOf,qstr,stamp} from './manage'
import Field from './Field.vue'
type Difference={kind:string;templateId:number|null;jobId:number|null;executorParam:string|null}
type Run={templateId:number;runKey:string;createdMs:number;rows:number}
type Row={rowNo:number;messageId:string;state:string;attempts:number}
const kinds:Record<string,string>={MISSING_JOB:'绑定的调度任务缺失',ORPHAN_JOB:'孤立的调度任务',WRONG_TEMPLATE:'任务参数与模板不符',UNBOUND_TEMPLATE:'定时模板未绑定',UNVERIFIED_PARAM:'无法验证任务参数'}
const states:Record<string,string>={KAFKA_ACCEPTED:'Kafka 已受理',UNKNOWN:'提交结果未知',SUBMITTING:'提交中',FILTERED:'规则拦截',DEFERRED:'待延时投递',CANCELLED:'已取消',READY:'待首次提交',REJECTED:'已明确拒绝'}
const tid=ref(''),loadedId=ref(0),runs=ref<Run[]>([]),active=ref<Run|null>(null),rows=ref<Row[]>([]),diffs=ref<Difference[]>([])
const diffBusy=ref(false),diffOK=ref(false),runBusy=ref(false),rowBusy=ref(false),working=ref(false),diffErr=ref(''),runErr=ref(''),rowErr=ref(''),notice=ref(''),actionErr=ref('')
let dSeq=0,rSeq=0,rowSeq=0
const path=(r:Run)=>'/templates/'+r.templateId+'/runs/'+encodeURIComponent(r.runKey)
async function audit(){const seq=++dSeq;diffBusy.value=true;diffOK.value=false;diffErr.value='';try{const x=asList<Difference>(await manage('/recovery/schedules'));if(seq===dSeq){diffs.value=x;diffOK.value=true}}catch(e){if(seq===dSeq)diffErr.value=messageOf(e)}finally{if(seq===dSeq)diffBusy.value=false}}
function candidate(d:Difference){
 if(d.templateId===null||!['MISSING_JOB','UNBOUND_TEMPLATE'].includes(d.kind))return null
 const orphans=diffs.value.filter(r=>r.kind==='ORPHAN_JOB'&&r.jobId!==null&&r.executorParam===String(d.templateId))
 return orphans.length===1 ? orphans[0].jobId : null
}
async function bind(d:Difference){
 const job=candidate(d)
 if(job===null||working.value||!window.confirm('将业务模板 #'+d.templateId+' 重新关联到现有调度任务 #'+job+'？不创建、删除、启动或触发任务。'))return
 working.value=true;actionErr.value='';notice.value=''
 try{await manage('/recovery/schedules/'+d.templateId+'/bind/'+job,'POST');notice.value='本地任务关联已更新。';await audit()}catch(e){actionErr.value=messageOf(e)}finally{working.value=false}
}
async function list(){
 const id=Number(tid.value);if(!Number.isSafeInteger(id)||id<1){runErr.value='请输入有效的正整数模板 ID。';return}
 const seq=++rSeq;++rowSeq;rowBusy.value=false;runBusy.value=true;active.value=null;rows.value=[];rowErr.value='';runErr.value='';loadedId.value=0;runs.value=[]
 try{const x=asList<Run>(await manage('/templates/'+id+'/runs'+qstr({limit:20})));if(seq===rSeq){if(!x.every(v=>v.templateId===id&&typeof v.runKey==='string'))throw Error('返回批次与模板不符');runs.value=x;loadedId.value=id}}
 catch(e){if(seq===rSeq)runErr.value=messageOf(e)}finally{if(seq===rSeq)runBusy.value=false}
}
async function select(r:Run){
 const seq=++rowSeq;rowBusy.value=true;active.value=r;rows.value=[];rowErr.value=''
 try{const x=asList<Row>(await manage(path(r)));if(seq===rowSeq)rows.value=x}catch(e){if(seq===rowSeq)rowErr.value=messageOf(e)}finally{if(seq===rowSeq)rowBusy.value=false}
}
async function runAction(r:Run,row?:Row){
 if(working.value||(row&&row.state!=='REJECTED'))return
 if(!window.confirm(row?'仅重试该明确被拒绝的行。若部署启用真实渠道，成功入队后可能产生真实投递。继续？':'只处理此批次未尝试的 READY 行。若部署启用真实渠道，成功入队后可能产生真实投递。继续？'))return
 working.value=true;actionErr.value='';notice.value=''
 try{
  if(row){const out=await manage<{messageId:string;status:string;detail?:string}>(path(r)+'/rows/'+row.rowNo+'/retry','POST');notice.value='已处理行 #'+row.rowNo+'；本次状态：'+(states[out.status]||out.status)+'。'}
  else {const out=await manage<{processed:number}>(path(r)+'/resume','POST');notice.value='本次处理 '+out.processed+' 行；请核对逐行状态。'}
 }catch(e){actionErr.value=messageOf(e)}finally{await select(r);working.value=false}
}
async function stale(){
 if(working.value||!window.confirm('把达到超时门槛的提交标为结果未知？此操作不发送消息，不会重新排队。'))return
 working.value=true;actionErr.value='';notice.value=''
 try{const r=await manage<{markedUnknown:number}>('/recovery/stale-submissions','POST');notice.value='本次标为结果未知：'+r.markedUnknown+' 条（未重发）。';if(active.value)await select(active.value)}catch(e){actionErr.value=messageOf(e)}finally{working.value=false}
}
onMounted(audit);onBeforeUnmount(()=>{dSeq++;rSeq++;rowSeq++})
</script>
<template>
<div class="recovery">
<section class="card"><div class="card-head"><div><div class="eyebrow">OPERATIONS / RECONCILIATION</div><h2>调度中心对账</h2></div><button class="outline" :disabled="diffBusy" @click="audit">刷新对账</button></div>
<p class="manage-sub">比对当前执行器组与模板绑定。查询只报告差异。仅在找到唯一匹配候选时，可手动重新关联本地模板；这不会新建、删除或触发调度任务。</p>
<p v-if="diffBusy" role="status">正在比对…</p><p v-else-if="diffErr" class="alert warn" role="alert">对账不可用：{{diffErr}}</p>
<div v-else-if="diffOK&&!diffs.length" class="empty"><strong>本次未发现调度绑定差异</strong></div>
<div v-else-if="diffOK" class="scroll-table"><table><thead><tr><th>差异</th><th>模板 ID</th><th>任务 ID</th><th>执行参数</th><th>操作</th></tr></thead><tbody><tr v-for="(d,i) in diffs" :key="i"><td>{{kinds[d.kind]||d.kind}}</td><td>{{d.templateId??'—'}}</td><td>{{d.jobId??'—'}}</td><td>{{d.executorParam??'—'}}</td><td><button v-if="candidate(d)!==null" class="text-btn" :disabled="working" @click="bind(d)">关联任务 #{{candidate(d)}}</button><span v-else>—</span></td></tr></tbody></table></div>
</section>
<section class="card"><div class="card-head"><div><div class="eyebrow">OPERATIONS / RUNS</div><h2>批次行恢复</h2></div></div>
<p class="manage-sub">新触发一次任务就是新批次，不能用它替代失败补发。先按定时模板查询，再选择原批次。</p>
<form class="admin-filter" @submit.prevent="list"><Field label="定时模板 ID" for-id="recovery-template-id"><input id="recovery-template-id" v-model="tid" type="number" min="1" step="1" required></Field><button class="outline" :disabled="runBusy||working">查询批次</button></form>
<p v-if="runErr" class="alert warn" role="alert">{{runErr}}</p><p v-if="runBusy" role="status">正在查询…</p>
<p v-else-if="loadedId&&!runs.length">模板 #{{loadedId}} 暂无批次记录。</p>
<div v-else-if="runs.length" class="scroll-table"><table><thead><tr><th>批次 Key</th><th>创建时间</th><th>行数</th><th></th></tr></thead><tbody><tr v-for="r in runs" :key="r.runKey"><td><code>{{r.runKey}}</code></td><td>{{stamp(r.createdMs)}}</td><td>{{r.rows}}</td><td><button class="text-btn" :disabled="working" @click="select(r)">查看行</button></td></tr></tbody></table></div>
<div v-if="active"><div class="card-head minor"><h3>批次 <code>{{active.runKey}}</code></h3><button class="outline" :disabled="working||rowBusy||!rows.some(r=>r.state==='READY')" @click="runAction(active)">继续未尝试行</button></div>
<p v-if="rowBusy" role="status">正在读取行…</p><p v-else-if="rowErr" class="alert warn" role="alert">{{rowErr}}</p><p v-else-if="!rows.length">当前批次没有可见行。</p>
<div v-else class="scroll-table"><table><thead><tr><th>行</th><th>原消息 ID</th><th>状态</th><th>尝试次数</th><th>操作</th></tr></thead><tbody><tr v-for="r in rows" :key="r.rowNo"><td>{{r.rowNo}}</td><td><code>{{r.messageId}}</code></td><td>{{states[r.state]||r.state}}</td><td>{{r.attempts}}</td><td><button v-if="r.state==='REJECTED'" class="text-btn" :disabled="working" @click="runAction(active,r)">重试此行</button><span v-else-if="r.state==='UNKNOWN'">核对证据，不重发</span><span v-else>—</span></td></tr></tbody></table></div></div>
</section>
<section class="card"><div class="card-head"><div><div class="eyebrow">OPERATIONS / RECOVERY</div><h2>标记卡住的提交</h2></div><button class="outline" :disabled="working" @click="stale">标为结果未知</button></div><p class="manage-sub">仅标记超时的 SUBMITTING 记录，便于人工核实；不会将未知结果自动重发。</p></section>
<p v-if="notice" class="ok-note" role="status">{{notice}}</p><p v-if="actionErr" class="alert warn" role="alert">{{actionErr}}</p>
</div>
</template>
<style scoped>.recovery{display:grid;gap:16px}.minor{margin-top:24px}.recovery table code{overflow-wrap:anywhere}</style>
