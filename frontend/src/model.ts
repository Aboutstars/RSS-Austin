export type Channel='EMAIL'|'FEISHU'
export type Dep={id:string,label:string,channel:Channel,mode:'fixture'|'local-backend',origin?:string,targetAliases:string[]}
export type Draft={messageId:string,templateId:string,messageType:'REALTIME'|'SUMMARY',receiver:string,subject:string,body:string,targetAlias:string,text:string}
export type Outbound={messageId:string, templateId:number, channel:Channel, messageType:Draft['messageType'], receiver?:string,subject?:string,body?:string,targetAlias?:string,text?:string}
export const channels:Channel[]=['EMAIL','FEISHU']
export const nameOf=(c:Channel)=>c==='EMAIL'?'QQ 邮箱':'飞书机器人'
export const isObj=(x:unknown):x is Record<string,unknown>=>typeof x==='object'&&x!==null&&!Array.isArray(x)
export const newID=()=>'rss-'+crypto.randomUUID()
export const draft=(d:Dep):Draft=>({messageId:newID(),templateId:'1',messageType:'REALTIME',receiver:'',subject:'',body:'',targetAlias:d.targetAliases[0]||'',text:''})
const loopback=(s:string)=>['127.0.0.1','localhost','[::1]'].includes(s)
export function readConfig(v:unknown):Dep[]{
 if(!isObj(v)||!Array.isArray(v.deployments)||!v.deployments.length)throw Error('缺少部署列表')
 const ids=new Set<string>(), origins=new Set<string>()
 return v.deployments.map(x=>{
  if(!isObj(x)||typeof x.id!=='string'||!/^[-a-zA-Z0-9_]{1,60}$/.test(x.id)||ids.has(x.id)||typeof x.label!=='string'||!x.label.trim()||!channels.includes(x.channel as Channel)||!['fixture','local-backend'].includes(String(x.mode)))throw Error('部署配置无效或部署 ID 重复')
  ids.add(x.id)
  if(!Array.isArray(x.targetAliases)||x.targetAliases.some(a=>typeof a!=='string'||!a.trim()||a.length>100||a.includes('://')))throw Error('群别名必须是非秘密名称')
  if(x.mode==='local-backend'){
   if(typeof x.origin!=='string')throw Error('缺少本机部署 origin')
   const u=new URL(x.origin)
   if(!/^https?:$/.test(u.protocol)||!loopback(u.hostname)||u.origin!==x.origin)throw Error('仅允许无路径的回环 origin')
   if(origins.has(u.origin))throw Error('每个真实渠道必须使用独立部署 origin');origins.add(u.origin)
  }
  return {id:x.id,label:x.label,channel:x.channel as Channel,mode:x.mode as Dep['mode'],origin:x.mode==='local-backend'?String(x.origin):undefined,targetAliases:Array.from(new Set(x.targetAliases as string[]))}
 })
}
export function makePayload(f:Draft,d:Dep):{data?:Outbound,errors:Record<string,string>}{
 const errors:Record<string,string>={}
 const req=(key:keyof Draft)=>{if(!String(f[key]).trim())errors[key]='此项不能为空'}
 req('messageId')
 const n=Number(f.templateId)
 if(!/^\d+$/.test(f.templateId.trim())||!Number.isSafeInteger(n)||n<1)errors.templateId='请输入安全范围内的正整数'
 if(!['REALTIME','SUMMARY'].includes(f.messageType))errors.messageType='请选择消息类型'
 const base:Outbound={messageId:f.messageId.trim(),templateId:n,channel:d.channel,messageType:f.messageType}
 if(d.channel==='EMAIL'){
  req('receiver');req('subject');req('body')
  if(f.receiver&&!/^[A-Za-z0-9_+-]+(?:\.[A-Za-z0-9_+-]+)*@[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?)+$/.test(f.receiver.trim()))errors.receiver='请填写单个有效的 ASCII 邮箱地址'
  Object.assign(base,{receiver:f.receiver.trim(),subject:f.subject,body:f.body})
 } else {
  req('text');if(!/^[a-z][a-z0-9-]{0,39}$/.test(f.targetAlias)||!d.targetAliases.includes(f.targetAlias))errors.targetAlias='请选择运行者批准的群别名'
  Object.assign(base,{targetAlias:f.targetAlias,text:f.text})
 }
 return {data:Object.keys(errors).length?undefined:base,errors}
}
export type Reply={status:number,body:unknown}
export type Feedback={state:'accepted'|'invalid'|'notReady'|'unknown'|'rejected',title:string,note:string,field?:string}
export const labels:Record<Feedback['state'],string>={accepted:'Kafka 已受理',invalid:'字段未通过',notReady:'未就绪或拒绝',unknown:'结果不明',rejected:'请求被拒绝'}
export function outcome(code:number,body:unknown,ch:Channel):Feedback{
 const valid=['messageId','templateId','messageType',...(ch==='EMAIL'?['receiver','subject','body']:['targetAlias','text'])]
 const field=isObj(body)&&typeof body.field==='string'&&valid.includes(body.field)?body.field:undefined
 const make=(state:Feedback['state'],note:string):Feedback=>({state,title:labels[state],note})
 if(code===202)return make('accepted','仅表示进入 Kafka，不等于渠道受理或送达。')
 if(code===400)return {...make('invalid',field?'已定位对应字段，请检查后手动提交。':'请检查请求字段；未返回可定位的字段名。'),field}
 if(code===503)return make('notReady','部署未就绪或拒绝请求。不会自动重发。')
 if(code>=400&&code<500&&code!==408)return make('rejected','请核对部署和请求配置。不会自动重发。')
 return make('unknown','没有可靠的受理结论。保留原消息 ID，先查询追踪，不自动重发。')
}
export type LogRow={id:string,channel:Channel,deployment:string,time:number,status:Feedback['state']}
export const storageKey='rss-austin.history.v1'
export const orderRows=(rows:LogRow[],row:LogRow)=>[row,...rows].slice(0,200)
export function loadRows(raw:string|null):LogRow[]{
 if(!raw)return []
 try{const rows:unknown=JSON.parse(raw);if(!Array.isArray(rows))return []
 return rows.filter((r):r is LogRow=>isObj(r)&&typeof r.id==='string'&&typeof r.deployment==='string'&&channels.includes(r.channel as Channel)&&Number.isFinite(r.time)&&Object.hasOwn(labels,String(r.status))).slice(0,200).map(({id,channel,deployment,time,status})=>({id,channel,deployment,time,status}))}catch{return []}
}
export const stageNames:Record<string,string>={API:'请求受理',CONSUMED:'消费',RULE:'规则判定',CHANNEL:'渠道调用',WRITEBACK:'结果写回',SMTP_ACCEPTED:'SMTP 服务已受理',FEISHU_ACCEPTED:'飞书接口已受理',MOCK_ACCEPTED:'Mock 已受理',KAFKA_ACCEPTED:'Kafka 已受理',RULE_FILTERED:'规则过滤',IDEMPOTENT_REPLAY:'幂等重放',CHANNEL_FAILED:'渠道失败',RATE_LIMITED:'限流',FEISHU_RATE_LIMITED:'飞书接口限流',UNKNOWN:'结果未知',TRACE_WRITE_FAILED:'追踪写回失败'}
export const displayStage=(x:string)=>Object.hasOwn(stageNames,x)?stageNames[x]:x||'未提供'
const eventNames:Record<string,string>={
 'API/ACCEPTED':'Kafka 已受理','API/REJECTED':'Kafka 发布被拒绝','API/TIMEOUT':'Kafka 确认超时',
 'CONSUMED/OBSERVED':'消息已消费','RULE/ALLOWED':'规则放行','RULE/LIMITED':'内容限频',
 'RULE/DAILY_LIMITED':'达到日限额','RULE/COMPLETED_REPLAY':'幂等重放',
 'RULE/RECIPIENT_NOT_ALLOWED':'目标不在允许名单','RULE/CONFLICT':'同 ID 载荷冲突',
 'CHANNEL/STARTED':'开始调用渠道','CHANNEL/FAILED':'渠道失败','CHANNEL/UNKNOWN':'渠道结果未知',
 'WRITEBACK/COMPLETED':'结果写回完成','WRITEBACK/FAILED':'已写回失败结果',
 'WRITEBACK/UNKNOWN':'已写回未知结果','WRITEBACK/ERROR':'写回未获确认'
}
export function displayEvent(stage:string,status:string):string{
 const key=stage+'/'+status
 if(Object.hasOwn(eventNames,key))return eventNames[key]
 if(stage==='CHANNEL'&&Object.hasOwn(stageNames,status))return displayStage(status)
 return displayStage(stage)
}
export type NodeRow={eventId:string,sequence:string,stage:string,status:string,occurredAtMs:number|null}
export type Attempt={kind:string,attemptId:string,lastObserved:string,channel:string,evidence?:string,conflictingStages:string[],nodes:NodeRow[]}
export type Trace={evidence:string,attempts:Attempt[]}
function word(x:unknown):string{return typeof x==='string'||typeof x==='number'?String(x):''}
export function parseTrace(v:unknown):Trace{
 if(!isObj(v)||!Object.hasOwn(v,'evidence')||!Array.isArray(v.attempts))throw Error('追踪响应结构不符合已提供的契约')
 const evidence=word(v.evidence)||(isObj(v.evidence)?word(v.evidence.status)||word(v.evidence.kind)||word(v.evidence.code):'')||'未识别的证据类型'
 const attempts=v.attempts.map((a):Attempt=>{
  if(!isObj(a)||!Array.isArray(a.nodes))throw Error('尝试缺少节点列表')
  const obs=isObj(a.lastObserved)?word(a.lastObserved.stage)||word(a.lastObserved.status):word(a.lastObserved)
  const c=a.conflictingStages
  const stages=Array.isArray(c)?c.map(e=>isObj(e)?word(e.stage)||word(e.code)||'未知冲突':word(e)).filter(Boolean):c===true?['有冲突']:word(c)?[word(c)]:[]
  const nodes=a.nodes.map((n):NodeRow=>{if(!isObj(n))throw Error('记录节点无效');return {eventId:word(n.eventId),sequence:word(n.sequence),stage:word(n.stage),status:word(n.status),occurredAtMs:typeof n.occurredAtMs==='number'&&Number.isFinite(n.occurredAtMs)?n.occurredAtMs:null}})
  return {kind:word(a.kind),attemptId:word(a.attemptId),channel:word(a.channel),evidence:word(a.evidence),lastObserved:obs,conflictingStages:stages,nodes}
 })
 return {evidence,attempts}
}
export const scenarios={normal:'正常受理',bad:'400 · 字段错误',notReady:'503 · 未就绪',badGateway:'502 · 结果不明',gatewayTimeout:'504 · 结果不明',timeout:'网络超时 · 结果不明',filtered:'规则过滤',rate:'限流',failed:'渠道失败',indeterminate:'渠道结果未知',writeFailed:'追踪写回失败'} as const
export type Scenario=keyof typeof scenarios
export function createFixture(){
 const ledger=new Map<string,Attempt[]>();let sequence=0
 const key=(d:Dep,id:string)=>JSON.stringify([d.id,d.channel,id])
 return {
  send(d:Dep,p:Outbound,scenario:Scenario):Reply{
    if(d.channel!==p.channel||d.mode!=='fixture')throw Error('夹具部署不匹配')
    if(scenario==='bad')return {status:400,body:{field:d.channel==='EMAIL'?'receiver':'targetAlias'}}
    if(scenario==='notReady')return {status:503,body:null}
    if(scenario==='timeout')throw Error('fixture timeout')
    if(scenario==='badGateway'||scenario==='gatewayTimeout')return {status:scenario==='badGateway'?502:504,body:null}
    const k=key(d,p.messageId), as=ledger.get(k)||[], now=Date.now()
    const mk=(kind:string,stage:string,offset:number):Attempt=>{const id=++sequence;return {kind,attemptId:kind.toLowerCase()+'-'+id,channel:d.channel,lastObserved:stage,conflictingStages:[],nodes:[{eventId:'evt-'+id,sequence:'1',stage,status:'OBSERVED',occurredAtMs:now+offset}]}}
    const custom:Partial<Record<Scenario,string>>={filtered:'RULE_FILTERED',rate:'RATE_LIMITED',failed:'CHANNEL_FAILED',indeterminate:'UNKNOWN',writeFailed:'TRACE_WRITE_FAILED'}
    const stage=custom[scenario]||(as.some(a=>a.lastObserved==='MOCK_ACCEPTED')?'IDEMPOTENT_REPLAY':'MOCK_ACCEPTED')
    ledger.set(k,[...as,mk('API_REQUEST','KAFKA_ACCEPTED',0),mk('CONSUMER_ATTEMPT',stage,1)])
    return {status:202,body:null}
  },
  query(d:Dep,id:string,unavailable=false):Reply{
   if(d.mode!=='fixture')throw Error('非夹具部署')
   if(unavailable)return {status:503,body:null}
   const attempts=ledger.get(key(d,id))||[]
   return {status:200,body:{evidence:attempts.length?'OBSERVED':'NO_VISIBLE_RECORDS',attempts}}
  }
 }
}
export const sameDeployment=(dep:Dep,origin:string)=>dep.mode==='fixture'||(origin===dep.origin&&loopback(new URL(origin).hostname))
export async function requestLocal(d:Dep,path:'/send'|'/send/feishu'|'/local/trace/query',payload:unknown):Promise<Reply>{
 if(d.mode!=='local-backend'||!sameDeployment(d,location.origin))throw Error('仅允许请求当前回环同源部署')
 if(path==='/send'&&d.channel!=='EMAIL'||path==='/send/feishu'&&d.channel!=='FEISHU')throw Error('渠道路径不匹配')
 const ctrl=new AbortController(), timer=setTimeout(()=>ctrl.abort(),10000)
 try{const r=await fetch(path,{method:'POST',headers:{'Content-Type':'application/json'},mode:'same-origin',credentials:'omit',redirect:'error',cache:'no-store',signal:ctrl.signal,body:JSON.stringify(payload)})
 let body:unknown=null;try{body=await r.json()}catch{/* status remains authoritative for sends */}
 return {status:r.status,body}
 }finally{clearTimeout(timer)}
}

// Bind a persisted submission to the same channel, mode and canonical origin.
// Older v1 rows have an unqualified deployment ID and cannot be routed automatically.
export const deploymentRef=(d:Dep)=>[d.id,d.mode,d.origin||''].join('|')
export const deploymentName=(r:string)=>r.split('|',1)[0]
const acceptanceCodes=['SMTP_ACCEPTED','FEISHU_ACCEPTED','MOCK_ACCEPTED']
const directFailureCodes=['FAILED','UNKNOWN','FEISHU_RATE_LIMITED','CHANNEL_FAILED','RATE_LIMITED','TRACE_WRITE_FAILED']
export function attemptSummary(a:Attempt,dep:Dep):{label:string;tone:string;warning?:string}{
 const channel=a.channel
 const statuses=a.nodes.filter(n=>n.stage==='CHANNEL'&&n.status!=='STARTED').map(n=>n.status)
 const codes=a.nodes.flatMap(n=>n.stage==='CHANNEL'?[n.status]:acceptanceCodes.includes(n.stage)&&['','OBSERVED','ACCEPTED','COMPLETED',n.stage].includes(n.status)?[n.stage]:[])
 const alleged=[a.lastObserved,channel,...codes,...a.nodes.map(n=>n.stage)].filter(x=>acceptanceCodes.includes(x))
 const wrongCode=alleged.some(s=>s==='FEISHU_ACCEPTED'&&dep.channel!=='FEISHU'||s==='SMTP_ACCEPTED'&&dep.channel!=='EMAIL')
 const wrongChannel=channels.includes(channel as Channel)&&dep.channel!==channel
 const contradiction=statuses.some(x=>directFailureCodes.includes(x))&&alleged.length>0
 const conflict=a.conflictingStages.length>0||channel==='CONFLICT'||a.evidence==='CONFLICT'
 if(wrongCode||wrongChannel||contradiction||conflict||(alleged.length>0&&(!codes.length||new Set(alleged).size>1))){
  return {label:'证据异常',tone:'unknown',warning:wrongCode||wrongChannel?'证据与查询部署的渠道不一致。不得据此判断受理。':'受理证据冲突或没有可核实节点。不得据此判断受理。'}
 }
 if(codes.length)return {label:displayStage(codes[0]),tone:'accepted'}
 const detail=[...a.nodes].reverse().find(n=>n.stage===a.lastObserved)||a.nodes.at(-1)
 if(detail)return {label:displayEvent(detail.stage,detail.status),tone:directFailureCodes.includes(detail.status)?'unknown':''}
 return {label:displayStage(a.lastObserved),tone:''}
}
