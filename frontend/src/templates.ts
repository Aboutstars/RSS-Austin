import { channels, isObj } from './model'
import type { Channel, Draft } from './model'

export type Template = {
 id:string; name:string; channel:Channel; templateId:string
 messageType:Draft['messageType']; subject:string; content:string
}
export const templateKey = 'rss-austin.templates.v1'
const samples:Template[] = [
 {id:'sample-email',name:'每周阅读摘要',channel:'EMAIL',templateId:'1001',messageType:'SUMMARY',
  subject:'本周技术精选',content:'你好，\n\n本周阅读摘要已整理完成，请查阅。'},
 {id:'sample-feishu',name:'订阅更新提醒',channel:'FEISHU',templateId:'1002',messageType:'REALTIME',
  subject:'',content:'订阅内容已更新，欢迎查看最新文章。'}
]
export function loadTemplates(raw:string|null):Template[]{
 if(raw===null)return samples.map(t=>({...t}))
 let parsed:unknown
 try{parsed=JSON.parse(raw)}catch{throw Error('本机模板数据不可读取')}
 if(!Array.isArray(parsed))throw Error('本机模板数据不可读取')
 return parsed.filter(isObj).filter(t=>typeof t.id==='string'&&typeof t.name==='string'&&
  channels.includes(t.channel as Channel)&&typeof t.templateId==='string'&&
  (t.messageType==='REALTIME'||t.messageType==='SUMMARY')&&typeof t.subject==='string'&&typeof t.content==='string')
  .map(({id,name,channel,templateId,messageType,subject,content})=>({id,name,channel,templateId,messageType,subject,content} as Template))
}
