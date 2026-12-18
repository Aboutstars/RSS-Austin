// Windows / macOS / Linux. Never sets a real mail/webhook credential or profile.
import {spawn,spawnSync} from 'node:child_process'
import {readFileSync,writeFileSync} from 'node:fs'
import {fileURLToPath} from 'node:url'
import {resolve} from 'node:path'
import {startFixture} from './full-fixture.mjs'
process.chdir(fileURLToPath(new URL('../',import.meta.url)))
const flags=new Set(process.argv.slice(2))
if([...flags].some(x=>!['--sources','--skip-build','--down'].includes(x)))throw Error('Usage: node scripts/full-demo.mjs [--sources] [--skip-build] | --down')
const project='rss-austin-full'
const compose=['compose','-p',project,'--env-file','.env','-f','docker-compose.yml','-f','compose.full.yml']
const vars=Object.create(null)
for(const line of readFileSync('.env','utf8').split(/\r?\n/)){
 const match=/^([A-Z][A-Z0-9_]*)=(.*)$/.exec(line)
 if(match)vars[match[1]]=match[2]
}
const env={...process.env}; const secrets=['MYSQL_ROOT_PASSWORD','RSS_MYSQL_PASSWORD','XXL_DB_PASSWORD','XXL_ADMIN_PASSWORD','XXL_ACCESS_TOKEN','RSS_DELIVERY_REDIS_PASSWORD','RSS_TRACE_REDIS_PASSWORD']
for(const key of [...secrets,'MYSQL_HOST_PORT','XXL_ADMIN_HOST_PORT','XXL_ADMIN_GROUP_ID','XXL_ADMIN_USERNAME','RSS_MYSQL_USER']){
 if(vars[key]!==undefined)env[key]=vars[key]
}
const cmd=(name,args,cwd='.',capture=false)=>{
 let exe=name, actual=args
 if(process.platform==='win32'&&['npm','mvn'].includes(name)){exe='cmd.exe';actual=['/d','/s','/c',[name,...args].join(' ')]} // only constant build commands
 const r=spawnSync(exe,actual,{cwd,env,encoding:'utf8',stdio:capture?['ignore','pipe','pipe']:'inherit'})
 if(r.error||r.status!==0)throw Error(`${name} failed (exit ${r.status??'unavailable'}); verify prerequisites and local ports.`)
 return capture?r.stdout:''
}
const docker=(...args)=>cmd('docker',[...compose,...args])
if(flags.has('--down')){docker('down');process.exit(0)}
for(const k of secrets){if(!/^[A-Za-z0-9_-]{12,}$/.test(env[k]||'')||env[k].startsWith('CHANGE_ME'))throw Error('Replace placeholder in .env: '+k)}
if(new Set(secrets.map(k=>env[k])).size!==secrets.length)throw Error('Use a different random value for each credential.')
const port=(k,d)=>{const n=Number(env[k]||d);if(!Number.isInteger(n)||n<1||n>65535)throw Error('Invalid port: '+k);return n}
const mysql=port('MYSQL_HOST_PORT',13306),admin=port('XXL_ADMIN_HOST_PORT',18080)
if(new Set([mysql,admin,8080,9999,29092,16379,16380,18443]).size!==8)throw Error('Full demo ports must be distinct.')
const user=env.RSS_MYSQL_USER||'rss_austin'
if(!/^[a-zA-Z0-9_]+$/.test(user))throw Error('Use a simple local MySQL username.')
let sources=flags.has('--sources')?JSON.parse(readFileSync('local/rss-sources.json','utf8')):[{id:'local-qa',url:'https://127.0.0.1:18443/feed.xml'}]
if(!Array.isArray(sources)||!sources.length||sources.some(s=>!s||typeof s.id!=='string'||!s.id.match(/^[a-z][a-z0-9_-]{0,47}$/)||typeof s.url!=='string'||new URL(s.url).protocol!=='https:'))throw Error('Invalid service-side list of trusted HTTPS sources.')
if(!flags.has('--skip-build')){
 cmd('npm',['ci'],'frontend')
 cmd('npm',['run','build'],'frontend')
 // Only change generated static output, not the checked-in fixture deployments.
 writeFileSync('frontend/dist/deployments.json',JSON.stringify({deployments:[{id:'full-email-mock',label:'本机 Kafka / Mock 邮件',channel:'EMAIL',mode:'local-backend',origin:'http://127.0.0.1:8080',targetAliases:[]},{id:'feishu-fixture',label:'飞书 · 仅页面夹具',channel:'FEISHU',mode:'fixture',targetAliases:['demo-reading']}]}))
 cmd('mvn',['-B','-DskipTests','package'])
}
docker('up','-d','--wait')
for(const topic of ['rss.email.realtime','rss.email.summary','rss.push.trace.v1']){
 docker('exec','-T','kafka','/opt/kafka/bin/kafka-topics.sh','--bootstrap-server','127.0.0.1:29092','--create','--if-not-exists','--topic',topic,'--partitions','1','--replication-factor','1')
}
const runId=(service)=>{
 const out=cmd('docker',[...compose,'exec','-T',service,'redis-cli','--raw','INFO','server'],'.',true)
 const r=/^run_id:([a-f0-9]{40})\r?$/m.exec(out);if(!r)throw Error('Cannot verify the local '+service+' instance');return r[1]
}
const business=runId('redis-business'),trace=runId('redis-trace')
if(business===trace)throw Error('The two Redis roles must be distinct.')
const broker='127.0.0.1:29092'
env.SPRING_PROFILES_ACTIVE='local-demo,local-kafka,local-trace'
env.SPRING_APPLICATION_JSON=JSON.stringify({
 'server.address':'127.0.0.1','server.port':8080,'server.forward-headers-strategy':'none',
 'spring.datasource.url':`jdbc:mysql://127.0.0.1:${mysql}/rss_austin?serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true&sslMode=DISABLED`,
 'spring.datasource.username':user,'spring.datasource.password':env.RSS_MYSQL_PASSWORD,
 'xxl.job.enabled':true,'xxl.job.admin.addresses':`http://127.0.0.1:${admin}/xxl-job-admin`,
 'xxl.job.admin.username':env.XXL_ADMIN_USERNAME||'admin','xxl.job.admin.password':env.XXL_ADMIN_PASSWORD,
 'xxl.job.admin.group-id':Number(env.XXL_ADMIN_GROUP_ID||1),'xxl.job.accessToken':env.XXL_ACCESS_TOKEN,
 'xxl.job.executor.appname':'rss-austin','xxl.job.executor.address':'http://host.docker.internal:9999/','xxl.job.executor.port':9999,
 'rss.kafka.enabled':true,'rss.kafka.bootstrap-servers':broker,'rss.push.trace.bootstrap-servers':broker,
 'rss.kafka.realtime':'rss.email.realtime','rss.kafka.summary':'rss.email.summary','rss.management.allow-real-send':false,
 'rss.push.mock-runtime.enabled':true,'rss.push.mail.mock.enabled':true,'rss.push.mail.mock.mode':'SUCCESS',
 'rss.push.delivery.enabled':true,'rss.push.delivery.host':'127.0.0.1','rss.push.delivery.port':16379,'rss.push.delivery.run-id':business,
 'rss.push.delivery.daily':100,'rss.push.trace.query-enabled':true,'rss.push.trace.projector-enabled':true,'rss.push.trace.publish-enabled':true,
 'rss.push.trace.redis.host':'127.0.0.1','rss.push.trace.redis.port':16380,'rss.push.trace.redis.run-id':trace,
 'rss.ingest.enabled':true,'rss.ingest.sources':sources
})
const fixture=flags.has('--sources')?null:await startFixture()
const javaArgs=['-jar',resolve('austin-web/target/austin-web-0.0.1-SNAPSHOT.jar'),
 '--spring.profiles.active=local-demo,local-kafka,local-trace','--rss.management.allow-real-send=false','--rss.push.mock-runtime.enabled=true']
if(fixture)javaArgs.unshift('-Djavax.net.ssl.trustStore='+fixture.trust,'-Djavax.net.ssl.trustStoreType=JKS')
let app
try{
 console.log('RSS-Austin local-only Mock: http://127.0.0.1:8080 ; check executor, then trigger jobs in Admin. Ctrl+C stops app; use --down for containers.')
 app=spawn('java',javaArgs,{env,stdio:'inherit'})
 for(const sig of ['SIGINT','SIGTERM'])process.once(sig,()=>app.kill('SIGTERM'))
 const code=await new Promise((ok,no)=>{app.once('error',no);app.once('exit',(c,s)=>ok(c??(s==='SIGTERM'?0:1)))})
 process.exitCode=code
} finally {fixture?.close()}
