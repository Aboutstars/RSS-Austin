import type {Channel} from './model'
import {isObj} from './model'
export type Mode='REALTIME'|'DAILY'
export type Rule={name:string;sourceId:string;keyword:string;mode:Mode;channel:Channel;receiver:string;quiet:boolean;enabled:boolean}
export type Subscription=Rule&{id:number}
export type Delivery={messageId:string;subscriptionId:number;channel:Channel;receiver:string;mode:Mode;state:string;dueMs:number;createdMs:number;attempts:number;itemCount:number}
const nat=(v:unknown):v is number=>typeof v==='number'&&Number.isSafeInteger(v)&&v>=0
const mode=(v:unknown)=>v==='REALTIME'||v==='DAILY'
const chan=(v:unknown)=>v==='EMAIL'||v==='FEISHU'
export const modeText=(v:Mode)=>v==='DAILY'?'每日汇总':'实时通知'
export function ruleList(raw:unknown):Subscription[]{
 if(!Array.isArray(raw)||!raw.every(r=>isObj(r)&&nat(r.id)&&r.id>0&&typeof r.name==='string'&&typeof r.sourceId==='string'&&typeof r.keyword==='string'&&mode(r.mode)&&chan(r.channel)&&typeof r.receiver==='string'&&typeof r.quiet==='boolean'&&typeof r.enabled==='boolean'))throw Error('订阅规则响应格式不符。')
 return raw
}
export function deliveryList(raw:unknown):Delivery[]{
 if(!Array.isArray(raw)||!raw.every(r=>isObj(r)&&typeof r.messageId==='string'&&r.messageId.length>0&&nat(r.subscriptionId)&&r.subscriptionId>0&&chan(r.channel)&&typeof r.receiver==='string'&&mode(r.mode)&&typeof r.state==='string'&&nat(r.attempts)&&nat(r.itemCount)&&nat(r.createdMs)&&nat(r.dueMs)))throw Error('投递响应格式不符，不能确认状态。')
 return raw
}
const labels:Record<string,string>={PENDING:'等待投递',SUBMITTING:'提交中',KAFKA_ACCEPTED:'Kafka 已受理',REJECTED:'提交已被拒绝',UNKNOWN:'提交结果未知',CANCELLED:'已取消'}
export const deliveryState=(state:string)=>Object.hasOwn(labels,state)?labels[state]:'未识别：'+state
