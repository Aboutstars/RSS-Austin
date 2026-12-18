// Standalone local HTTPS feed; no traffic to public hosts. Keys exist only during this run.
import {mkdtempSync,rmSync,readFileSync} from 'node:fs'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {randomBytes,createHash} from 'node:crypto'
import {spawnSync} from 'node:child_process'
import {createServer} from 'node:https'
export async function startFixture(port=18443) {
 const dir=mkdtempSync(join(tmpdir(),'rss-fixture-')), key=join(dir,'fixture.p12'), ca=join(dir,'public.cer'), trust=join(dir,'trust.jks')
 const password=randomBytes(32).toString('hex')
 const run=(...args)=>{const r=spawnSync('keytool',args,{encoding:'utf8',env:{...process.env,RSS_FIXTURE_TEMP:password}});if(r.status!==0)throw Error('Failed to create private HTTPS fixture with JDK keytool.')}
 let server
 try {
  run('-genkeypair','-alias','fixture','-keyalg','RSA','-keysize','2048','-validity','2','-dname','CN=localhost','-ext','SAN=ip:127.0.0.1,dns:localhost','-keystore',key,'-storetype','PKCS12','-storepass:env','RSS_FIXTURE_TEMP')
  run('-exportcert','-alias','fixture','-keystore',key,'-storepass:env','RSS_FIXTURE_TEMP','-file',ca)
  run('-importcert','-noprompt','-alias','fixture','-file',ca,'-keystore',trust,'-storetype','JKS','-storepass:env','RSS_FIXTURE_TEMP')
  server=createServer({pfx:readFileSync(key),passphrase:password},(req,res)=>{
   if(req.method!=='GET'||req.url!=='/feed.xml'){res.writeHead(404).end();return}
   try{
    const body=readFileSync(new URL('../docs/full-demo/fixture.xml',import.meta.url))
    const etag='"'+createHash('sha256').update(body).digest('hex')+'"'
    if(req.headers['if-none-match']===etag){res.writeHead(304,{etag}).end();return}
    res.writeHead(200,{'content-type':'application/rss+xml; charset=utf-8',etag}).end(body)
   }catch{res.writeHead(500).end()}
  })
  await new Promise((resolve,reject)=>{server.once('error',reject);server.listen(port,'127.0.0.1',resolve)})
  return {trust,port:server.address().port,close(){server.close();rmSync(dir,{recursive:true,force:true})}}
 } catch(e){if(server?.listening)server.close();rmSync(dir,{recursive:true,force:true});throw e}
}
