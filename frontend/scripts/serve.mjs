// Zero-dependency offline fixture preview. This is NOT an API proxy.
import {createServer} from 'node:http'
import {readFile,access} from 'node:fs/promises'
import {fileURLToPath} from 'node:url'
const root=new URL('../dist/',import.meta.url), host='127.0.0.1',port=4174,authority=host+':'+port
const files=new Map([['/','index.html'],['/index.html','index.html'],['/deployments.json','deployments.json']])
try{await access(new URL('index.html',root))}catch{console.error('缺少 dist，请先运行 npm ci 和 npm run build。');process.exit(1)}
const types={html:'text/html; charset=utf-8',json:'application/json',js:'text/javascript; charset=utf-8',css:'text/css; charset=utf-8'}
const server=createServer(async(req,res)=>{
 const finish=(n,s)=>{res.writeHead(n,{'Content-Type':'text/plain; charset=utf-8','Cache-Control':'no-store'});res.end(s)}
 if(req.headers.host!==authority||(req.headers.origin&&req.headers.origin!=='http://'+authority))return finish(403,'Local origin only')
 if(!['GET','HEAD'].includes(req.method||''))return finish(405,'Static preview only. No sending or forwarding.')
 const path=(req.url||'').split('?')[0]
 const f=files.get(path)??(/^\/assets\/[a-zA-Z0-9_.-]+\.(js|css)$/.test(path)?path.slice(1):null)
 if(!f)return finish(404,'Not found')
 try{const bytes=await readFile(fileURLToPath(new URL(f,root)));res.writeHead(200,{'Content-Type':types[f.split('.').pop()],'Cache-Control':'no-store','X-Content-Type-Options':'nosniff','Referrer-Policy':'no-referrer','Content-Security-Policy':"default-src 'self'; connect-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; object-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"});res.end(req.method==='HEAD'?undefined:bytes)}catch{finish(404,'Not found')}
})
server.on('error',err=>{console.error(err.code==='EADDRINUSE'?'4174 已占用；请退出占用进程或使用 npm run dev。':err.message);process.exitCode=1})
server.listen(port,host,()=>console.log('RSS-Austin offline fixture: http://'+authority+' (Ctrl+C to stop)'))
