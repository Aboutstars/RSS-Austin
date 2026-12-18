import test from 'node:test'
import assert from 'node:assert/strict'
import {createFixture,displayEvent,draft,makePayload,readConfig,parseTrace,sameDeployment,outcome,requestLocal,loadRows,orderRows} from '../src/model.ts'
import type {Dep,Draft,Outbound} from '../src/model.ts'
const mail:Dep={id:'mail-fixture',label:'Mail',channel:'EMAIL',mode:'fixture',targetAliases:[]}
const fs:Dep={id:'feishu-fixture',label:'FS',channel:'FEISHU',mode:'fixture',targetAliases:['demo']}
const form:Draft={...draft(mail),messageId:'rss-test',receiver:'reader@example.test',subject:'Fixture',body:'Mock body',targetAlias:'demo',text:'Fixture'}
const mailPayload=makePayload(form,mail).data!, feishuPayload=makePayload(form,fs).data!
test('distinct exact payloads and integer template ID; no address in Feishu',()=>{
 assert.deepEqual(Object.keys(mailPayload).sort(),['body','channel','messageId','messageType','receiver','subject','templateId'].sort())
 assert.deepEqual(Object.keys(feishuPayload).sort(),['channel','messageId','messageType','targetAlias','templateId','text'].sort())
 assert.equal(typeof mailPayload.templateId,'number');assert.ok(makePayload({...form,templateId:'1.5'},mail).errors.templateId)
 assert.ok(makePayload({...form,templateId:'0'},mail).errors.templateId)
 assert.ok(makePayload({...form,receiver:'a@example.test,b@example.test'},mail).errors.receiver)
 assert.ok(makePayload({...form,targetAlias:'unapproved'},fs).errors.targetAlias)
})
test('trace labels distinguish accepted channel, replay, writeback and future codes',()=>{
 assert.equal(displayEvent('CHANNEL','FEISHU_ACCEPTED'),'飞书接口已受理')
 assert.equal(displayEvent('RULE','COMPLETED_REPLAY'),'幂等重放')
 assert.equal(displayEvent('WRITEBACK','FAILED'),'已写回失败结果')
 assert.equal(displayEvent('NEW_STAGE','FUTURE'),'NEW_STAGE')
})
test('invalid or remote deployment configuration fails closed',()=>{
 assert.equal(readConfig({deployments:[mail,fs]}).length,2)
 for(const x of ['https://example.test','http://127.0.0.1:8000/path','http://n:p@127.0.0.1:8000']){
  assert.throws(()=>readConfig({deployments:[{...mail,mode:'local-backend',origin:x}]}))}
 assert.throws(()=>readConfig({deployments:[mail,mail]}))
 assert.throws(()=>readConfig({deployments:[{...fs,targetAliases:['https://example.test/secret']}]}))
 assert.equal(sameDeployment({...mail,mode:'local-backend',origin:'http://127.0.0.1:9999'},'http://127.0.0.1:5173'),false)
})
test('status and 400 field mapping do not invent channel delivery',()=>{
 assert.equal(outcome(202,{},'EMAIL').title,'Kafka 已受理')
 assert.equal(outcome(400,{field:'receiver'},'EMAIL').field,'receiver')
 assert.equal(outcome(400,{field:'receiver'},'FEISHU').field,undefined)
 assert.equal(outcome(503,null,'EMAIL').state,'notReady')
 for(const c of [0,200,502,504,408,500])assert.equal(outcome(c,null,'EMAIL').state,'unknown')
})
test('isolated ledgers preserve API and consumer attempts for replay',()=>{
 const fixture=createFixture()
 assert.equal(fixture.send(mail,mailPayload,'normal').status,202)
 assert.equal(parseTrace(fixture.query(fs,mailPayload.messageId).body).evidence,'NO_VISIBLE_RECORDS')
 fixture.send(mail,mailPayload,'normal')
 const t=parseTrace(fixture.query(mail,mailPayload.messageId).body)
 assert.deepEqual(t.attempts.map(x=>x.lastObserved),['KAFKA_ACCEPTED','MOCK_ACCEPTED','KAFKA_ACCEPTED','IDEMPOTENT_REPLAY'])
 assert.equal(new Set(t.attempts.map(a=>a.attemptId)).size,4)
 assert.throws(()=>fixture.send(fs,mailPayload,'normal'))
})
test('trace absence and offline service distinct; branch fixtures are labelled',()=>{
 const fixture=createFixture();assert.equal(fixture.query(mail,'missing',true).status,503)
 assert.equal(parseTrace(fixture.query(mail,'missing').body).evidence,'NO_VISIBLE_RECORDS')
 for(const [scenario,stage] of [['filtered','RULE_FILTERED'],['rate','RATE_LIMITED'],['failed','CHANNEL_FAILED'],['indeterminate','UNKNOWN'],['writeFailed','TRACE_WRITE_FAILED']] as const){
  const p:Outbound={...mailPayload,messageId:scenario};fixture.send(mail,p,scenario)
  assert.equal(parseTrace(fixture.query(mail,scenario).body).attempts.at(-1)?.lastObserved,stage)}
 assert.throws(()=>parseTrace({html:'not a trace'}))
})
test('raw unknown stages, attempt IDs, and conflicting stages survive decoding',()=>{
 const t=parseTrace({evidence:'PARTIAL',attempts:[{kind:'CONSUMER',attemptId:'a',lastObserved:{stage:'NEW_STAGE'},channel:'FEISHU',conflictingStages:['X','Y'],nodes:[{eventId:'e',sequence:8,stage:'NEW_STAGE',status:'PARTIAL',occurredAtMs:50}]}]})
 assert.equal(t.attempts[0].lastObserved,'NEW_STAGE');assert.deepEqual(t.attempts[0].conflictingStages,['X','Y']);assert.equal(t.attempts[0].nodes[0].sequence,'8')
})
test('history uses whitelisted keys and bounds',()=>{
 const r={id:'m',deployment:'m0',channel:'EMAIL' as const,time:1,status:'unknown' as const}
 const x=loadRows(JSON.stringify([{...r,receiver:'redacted',text:'secret'}]));assert.deepEqual(x,[r])
 assert.deepEqual(loadRows('broken'),[]);assert.equal(orderRows(Array(200).fill(r),r).length,200)
})
test('mocked live adapter sends only same-origin POST, exact route and no credentials; no retries',async()=>{
 const orig=globalThis.fetch, calls:{url:string,opts:RequestInit}[]=[]
 const dep={...mail,id:'local-mail',mode:'local-backend' as const,origin:'http://127.0.0.1:8000'}
 Object.defineProperty(globalThis,'location',{value:{origin:dep.origin},configurable:true})
 globalThis.fetch=(async(u:RequestInfo|URL,init?:RequestInit)=>{calls.push({url:String(u),opts:init!});return new Response(null,{status:504})}) as typeof fetch
 try{
  const got=await requestLocal(dep,'/send',mailPayload);assert.equal(got.status,504);assert.equal(calls.length,1)
  assert.equal(calls[0].url,'/send');assert.equal(calls[0].opts.credentials,'omit');assert.equal(calls[0].opts.mode,'same-origin');assert.equal(calls[0].opts.redirect,'error')
  assert.deepEqual(JSON.parse(String(calls[0].opts.body)),mailPayload)
  await assert.rejects(requestLocal({...dep,origin:'http://127.0.0.1:9000'},'/send',mailPayload));await assert.rejects(requestLocal(dep,'/send/feishu',mailPayload));assert.equal(calls.length,1)
  await requestLocal({...dep,channel:'FEISHU'},'/send/feishu',feishuPayload);await requestLocal(dep,'/local/trace/query',{messageId:'rss-test'})
  assert.deepEqual(calls.map(c=>c.url),['/send','/send/feishu','/local/trace/query'])
 }finally{globalThis.fetch=orig;Reflect.deleteProperty(globalThis,'location')}
})
test('real QQ and Feishu may not share a configured origin',()=>{
 const origin='http://127.0.0.1:8000'
 assert.throws(()=>readConfig({deployments:[{...mail,mode:'local-backend',origin},{...fs,mode:'local-backend',origin}]}))
})

test('deployment reference binds history to original mode and origin',async()=>{
 const {deploymentRef}=await import('../src/model.ts')
 const a={...mail,mode:'local-backend' as const,origin:'http://127.0.0.1:8734'}
 assert.notEqual(deploymentRef(a),deploymentRef(mail))
 assert.notEqual(deploymentRef(a),deploymentRef({...a,origin:'http://127.0.0.1:8735'}))
})

test('valid channel acceptance nodes versus incompatible or conflicting evidence',async()=>{
 const {attemptSummary}=await import('../src/model.ts')
 const snapshot=(status:string,channel=status,conflictingStages:unknown[]=[])=>
  parseTrace({evidence:'OBSERVED_ONLY',attempts:[{kind:'CONSUME',attemptId:'c1',lastObserved:'WRITEBACK',channel,conflictingStages,nodes:[{eventId:'e1',sequence:1,stage:'CHANNEL',status,occurredAtMs:1},{eventId:'e2',sequence:2,stage:'WRITEBACK',status:'COMPLETED',occurredAtMs:2}]}]}).attempts[0]
 assert.equal(attemptSummary(snapshot('SMTP_ACCEPTED'),mail).tone,'accepted')
 assert.equal(attemptSummary(snapshot('SMTP_ACCEPTED'),mail).label,'SMTP 服务已受理')
 assert.equal(attemptSummary(snapshot('FEISHU_ACCEPTED'),mail).label,'证据异常')
 assert.equal(attemptSummary(snapshot('FAILED','SMTP_ACCEPTED'),mail).label,'证据异常')
 assert.equal(attemptSummary(snapshot('SMTP_ACCEPTED','SMTP_ACCEPTED',[{stage:'CHANNEL'}]),mail).label,'证据异常')
 assert.equal(attemptSummary(snapshot('FEISHU_ACCEPTED'),fs).tone,'accepted')
})
