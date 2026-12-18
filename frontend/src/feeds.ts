export type FeedSource = {
 id:string; status:string; lastAttemptMs:number|null; lastSuccessMs:number|null;
 inserted:number; duplicates:number
}
export type FeedCatalog = {enabled:boolean; sources:FeedSource[]}
export type FeedItem = {
 sourceId:string; itemHash:string; title:string; link:string|null; summary:string|null;
 publishedMs:number|null; collectedMs:number
}
const object=(v:unknown):v is Record<string,unknown>=>typeof v==='object'&&v!==null&&!Array.isArray(v)
const natural=(v:unknown):v is number=>typeof v==='number'&&Number.isSafeInteger(v)&&v>=0
const time=(v:unknown)=>v===null||natural(v)
const optionalText=(v:unknown)=>v===null||typeof v==='string'
const flags:Record<string,readonly [string,string]>={
 UNSEEN:['尚未采集','muted'],OK:['采集成功','good'],NOT_MODIFIED:['源内容未变','good'],
 FAILED:['采集失败','bad'],BUSY:['采集中','neutral'],CONFIG_MISMATCH:['配置不一致','bad'],
 INTERRUPTED:['采集中断','bad'],LEASE_EXPIRED:['采集租约过期','bad']
}
export const sourceFlag=(v:string)=>Object.hasOwn(flags,v)?flags[v]:['未知状态：'+v,'muted']
function validSource(v:unknown):v is FeedSource {
 return object(v)&&typeof v.id==='string'&&v.id!==''&&typeof v.status==='string'&&v.status!==''&&time(v.lastAttemptMs)&&time(v.lastSuccessMs)&&natural(v.inserted)&&natural(v.duplicates)
}
export function catalog(v:unknown):FeedCatalog {
 if(!object(v)||typeof v.enabled!=='boolean'||!Array.isArray(v.sources)||!v.sources.every(validSource)||new Set(v.sources.map(s=>s.id)).size!==v.sources.length)
  throw Error('订阅源响应格式不符，无法判断当前配置或状态。')
 return {enabled:v.enabled,sources:v.sources}
}
export function entries(v:unknown,sourceId:string,limit:number):FeedItem[]{
 if(!Array.isArray(v)||v.length>limit||!v.every(x=>object(x)&&x.sourceId===sourceId&&typeof x.itemHash==='string'&&!!x.itemHash&&typeof x.title==='string'&&optionalText(x.link)&&optionalText(x.summary)&&time(x.publishedMs)&&natural(x.collectedMs))||new Set(v.map(i=>i.itemHash)).size!==v.length)
  throw Error('条目响应格式不符，无法作为所选订阅源的内容。')
 return v
}
