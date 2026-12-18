import { isObj } from './model'

export type Id=number|string
export type Account={ id:Id; name:string; channel:string; configRef:string; status?:string; createdAt?:string; updatedAt?:string }
export type TemplateInput={name:string;owner:string;receiverType:string;category:string;shield:string;mode:string;channel:string;accountId:Id;subject:string;body:string}
export type ManagedTemplate=TemplateInput&{id:Id;status:string;xxlJobId?:Id|null;cron?:string|null;createdAt?:string;updatedAt?:string;messageType?:string}
export type Audience={rows:number;filename:string}
export type TestResult={messageId?:string;status?:string;detail?:string}
export type TraceRow={messageId?:string;receiver?:string;stage?:string;channelEvidence?:string;at?:string|number;channel?:string;detail?:string}
export type Rollup={templateId?:Id;date?:string;counts:Record<string,number>;channelCounts?:Record<string,number>;rows:TraceRow[]}
export type Job={id?:Id;jobId?:Id;xxlJobId?:Id;cron?:string;status?:string;running?:boolean;state?:string;message?:string;detail?:string;nextTriggerTime?:string|number;nextAt?:string;lastAt?:string;enabled?:boolean}
export const itemId=(x:Id)=>encodeURIComponent(String(x))
export const qstr=(params:Record<string,unknown>)=>{const q=new URLSearchParams();for(const [k,v] of Object.entries(params))if(v!==''&&v!==null&&v!==undefined)q.set(k,String(v));return q.size?'?'+q.toString():''}
export class ManagementError extends Error {constructor(message:string,readonly status:number,readonly field?:string,readonly dispatch?:TestResult){super(message)}}
type Method='GET'|'POST'|'PUT'|'DELETE'
export async function manage<T>(path:string,method:Method='GET',payload?:unknown):Promise<T>{
 if(!['127.0.0.1','localhost','[::1]'].includes(window.location.hostname)||!path.startsWith('/')||path.startsWith('//'))throw new ManagementError('管理接口只在同源回环页面使用。',0)
 const t=new AbortController();const timer=setTimeout(()=>t.abort(),12000)
 const multipart=payload instanceof FormData
 try {
  const r=await fetch('/api/manage'+path,{method,mode:'same-origin',redirect:'error',credentials:'omit',cache:'no-store',headers:payload===undefined||multipart?undefined:{'Content-Type':'application/json'},body:payload===undefined?undefined:multipart?payload:JSON.stringify(payload),signal:t.signal})
  if(r.status===204)return undefined as T
  const json=r.headers.get('content-type')?.includes('json')
  let data:unknown; if(json)try{data=await r.json()}catch{/* reject invalid JSON below */}
  if(!r.ok)throw new ManagementError(isObj(data)&&typeof data.error==='string'?data.error:isObj(data)&&typeof data.message==='string'?data.message:`管理服务响应 HTTP ${r.status}`,r.status,isObj(data)&&typeof data.field==='string'?data.field:undefined,isObj(data)&&typeof data.status==='string'?{status:data.status,messageId:typeof data.messageId==='string'?data.messageId:undefined,detail:typeof data.detail==='string'?data.detail:undefined}:undefined)
  if(data===undefined)throw new ManagementError('当前同源地址未返回管理 API 的 JSON。请确认后端和本机代理已启动。',r.status)
  return data as T
 }catch(e){
  if(e instanceof ManagementError)throw e
  throw new ManagementError(method==='GET'?'管理服务不可用或请求超时。':'请求结果未确认，请刷新列表核对；本页不会自动重试。',0)
 }finally{clearTimeout(timer)}
}
export const messageOf=(e:unknown)=>e instanceof Error?e.message:'无法完成，请稍后核对。'
export function asList<T>(v:unknown):T[]{if(!Array.isArray(v))throw new Error('服务器未返回列表数据。');return v as T[]}
export const variableNames=(...text:string[])=>Array.from(new Set(text.flatMap(t=>[...t.matchAll(/\{\$([A-Za-z_][A-Za-z0-9_]{0,39})\}/g)].map(m=>m[1]))))
export const today=()=>{return new Date().toISOString().slice(0,10)}
export const channelLabel=(v:string)=>({EMAIL:'QQ 邮箱',FEISHU:'飞书机器人',DINGTALK:'钉钉',WECHAT:'企业微信',SMS:'短信'}[v]||v)
export const categoryLabel=(v:string)=>({NOTICE:'通知',MARKETING:'营销',OTP:'验证码'}[v]||v)
export const shieldLabel=(v:string)=>({NONE:'不处理',BLOCK:'夜间拦截',DEFER:'延至 09:00'}[v]||v)
export const stageLabel=(v:string)=>({SMTP_ACCEPTED:'SMTP 已受理',FEISHU_ACCEPTED:'飞书已受理',MOCK_ACCEPTED:'Mock 已受理',KAFKA_ACCEPTED:'Kafka 已受理',ACCEPTED:'已受理',FAILED:'失败',UNKNOWN:'结果未知',RECALLED:'已撤回',REJECTED:'请求被拒绝',DEFERRED:'待处理（延后）',FILTERED:'规则拦截',RULE_FILTERED:'规则拦截'}[v]||v)
export const stamp=(v:unknown)=>{if(typeof v!=='string'&&typeof v!=='number')return '—';const d=new Date(v);return Number.isFinite(d.getTime())?d.toLocaleString('zh-CN',{hour12:false}):String(v)}

export const evidenceLabel=(v:string)=>({FAILED:'渠道失败',UNKNOWN:'渠道结果未知',CONFLICT:'证据冲突',MULTIPLE_OUTCOMES:'多个渠道结果',RESULT_NOT_OBSERVED:'没有观察到渠道结果',NO_VISIBLE_RECORDS:'无可见链路记录',TRACE_DISABLED:'链路未启用',TRACE_UNAVAILABLE:'链路不可用',NOT_QUERIED:'未查询'}[v]||stageLabel(v))
