import {test,expect} from '@playwright/test'
import {mkdirSync} from 'node:fs'
import {resolve} from 'node:path'
const out=resolve(process.env.SCREENSHOT_DIR||'artifacts/screenshots')
mkdirSync(out,{recursive:true})
test('management workflow against intercepted same-origin API, no outbound',async({page})=>{
 const requests:{method:string,path:string,data?:unknown}[]=[]
 const accounts=[{id:1,name:'订阅邮件',channel:'EMAIL',configRef:'qq-smtp'}]
 const templates:any[]=[];let seq=101,audience={rows:0,filename:''},running=false
 const trace={templateId:101,date:'2026-12-18',counts:{KAFKA_ACCEPTED:1,UNKNOWN:1},channelCounts:{NO_VISIBLE_RECORDS:1,NOT_QUERIED:1},rows:[{messageId:'fixture-001',receiver:'reader@example.test',stage:'KAFKA_ACCEPTED',channelEvidence:'NO_VISIBLE_RECORDS',at:1797609600000},{messageId:'fixture-002',receiver:'reader@example.test',stage:'UNKNOWN',channelEvidence:'NOT_QUERIED',at:1797609601000}]}
 await page.route('**/api/manage/**',async route=>{
  const request=route.request(), url=new URL(request.url()),path=url.pathname.replace('/api/manage',''),method=request.method();let data:any
  if(request.headers()['content-type']?.includes('application/json'))data=request.postDataJSON()
  else if(request.postData())data=request.postData()
  requests.push({method,path,data})
  const json=(x:any,status=200)=>route.fulfill({status,json:x})
  const empty=()=>route.fulfill({status:204})
  if(path==='/accounts'&&method==='GET')return json(accounts.filter(a=>a.name.includes(url.searchParams.get('q')||'')))
  if(path==='/accounts'&&method==='POST'){const a={id:accounts.length+1,...data};accounts.push(a);return json(a)}
  const a=path.match(/^\/accounts\/(\d+)$/)
  if(a){const i=accounts.findIndex(x=>x.id===Number(a[1]));if(i<0)return json({error:'没有账号'},404)
    if(method==='PUT')accounts[i]={...accounts[i],...data}
    if(method==='DELETE'){accounts.splice(i,1);return empty()}
    return json(accounts[i])}
  if(path==='/templates'&&method==='GET')return json(templates.filter(t=>t.name.includes(url.searchParams.get('q')||'')))
  if(path==='/templates'&&method==='POST'){const t={...data,id:seq++,status:'ACTIVE',xxlJobId:data.mode==='SCHEDULED'?77:null};delete t.cron;templates.push(t);return json(t)}
  if(path==='/templates/batch-delete'){for(const id of data.ids){const idx=templates.findIndex(t=>t.id===id);if(idx>=0)templates.splice(idx,1)}return empty()}
  if(path.startsWith('/traces/'))return json(trace)
  const m=path.match(/^\/templates\/(\d+)(?:\/(.+))?$/)
  const item=m&&templates.find(t=>t.id===Number(m[1]))
  if(item&&m){
   if(!m[2]&&method==='PUT')Object.assign(item,data)
   if(!m[2])return json(item)
   if(m[2]==='copy'){const t={...item,id:seq++,name:item.name+'（副本）'};templates.push(t);return json(t)}
   if(m[2]==='schedule')return json({id:77,description:'测试任务',cron:'0',running,nextTriggerTime:0})
   if(m[2]==='audience'){if(method==='POST')audience={rows:1,filename:'fixture.csv'};return json(audience)}
   if(m[2]==='test')return json({messageId:'fixture-002',status:'UNKNOWN',detail:'模拟的受理超时'},502)
   if(m[2]==='trigger')return empty()
   if(m[2]==='stop'){running=false;return empty()}
   if(m[2]==='recall'){item.status='RECALLED';return json(item)}
  }
  throw new Error('Unexpected fixture endpoint '+path)
 })
 await page.route('**/*',r=>r.request().url().includes('/api/manage/')?r.fallback():r.request().method()==='POST'?r.abort():r.continue())
 page.on('dialog',dialog=>dialog.accept())
 const nav=(name:string)=>page.getByRole('navigation').getByRole('button',{name,exact:true}).click()
 const snap=(name:string)=>page.screenshot({path:resolve(out,name+'.png'),fullPage:true})
 await page.goto('/');await expect(page.getByText('没有匹配的模板')).toBeVisible()
 await nav('账号管理');await page.getByRole('button',{name:'新建账号'}).click()
 await page.locator('#account-name').fill('飞书订阅账号');await page.locator('#account-channel').selectOption('FEISHU');await expect(page.locator('#account-ref')).toHaveValue('feishu-webhook');await snap('13-account-form')
 await page.getByRole('button',{name:'保存账号'}).click()
 const accountRow=page.getByRole('row').filter({hasText:'飞书订阅账号'});await accountRow.getByRole('button',{name:'详情'}).click();await expect(page.getByRole('heading',{name:'飞书订阅账号'})).toBeVisible()
 await page.getByRole('button',{name:'编辑账号'}).click();await page.locator('#account-name').fill('飞书工作台');await page.getByRole('button',{name:'保存账号'}).click();await expect(page.getByRole('row').filter({hasText:'飞书工作台'})).toBeVisible()
 await nav('消息模板');await page.getByRole('button',{name:'新建模板'}).click()
 await page.locator('#mt-name').fill('订阅提醒');await page.locator('#mt-owner').fill('测试人员');await page.locator('#mt-channel').selectOption('FEISHU')
 await page.locator('#mt-category').selectOption('MARKETING');await page.locator('#mt-shield').selectOption('DEFER')
 await page.locator('#mt-body').fill('你好，{$name}。');await page.locator('#mt-mode').selectOption('SCHEDULED');await page.locator('#mt-cron').fill('0')
 await expect(page.getByText('已识别：',{exact:false})).toBeVisible();await snap('14-template-form')
 await page.getByRole('button',{name:'保存模板'}).click();await expect(page.getByText('Admin 确认已停止')).toBeVisible();await expect(page.getByRole('button',{name:'立即触发',exact:true})).toBeDisabled()
 await page.locator('#mt-csv').setInputFiles({name:'fixture.csv',mimeType:'text/csv',buffer:Buffer.from('userId,name\ndemo-reading,测试\n')})
 await page.getByRole('button',{name:'上传名单'}).click();await expect(page.getByText('已上传：fixture.csv · 1 行')).toBeVisible()
 await expect(page.getByRole('button',{name:'启动任务',exact:true})).toBeDisabled()
 expect(requests.some(x=>x.path.endsWith('/trigger'))).toBe(false)
 await snap('15-template-audience')
 await page.getByRole('button',{name:'立即触发',exact:true}).click();await expect(page.getByText('XXL-JOB 已接受触发请求；不表示消息已发送。')).toBeVisible()
 await page.getByRole('button',{name:'编辑模板'}).click();await expect(page.locator('#mt-cron')).toHaveValue('0')
 await page.getByRole('button',{name:'取消',exact:true}).click()
 await page.locator('#mt-search').fill('订阅');await page.getByRole('button',{name:'搜索'}).click()
 const template=page.getByRole('row').filter({hasText:'订阅提醒'});await expect(template).toBeVisible();await snap('16-template-list')
 await template.getByRole('button',{name:'试发',exact:true}).click();await page.locator('#mt-test-receiver').fill('demo-reading');await page.locator('#mt-var-name').fill('示例')
 await snap('17-template-test-dialog');await page.getByRole('button',{name:'确认提交试发'}).click();await expect(page.getByText('fixture-002',{exact:true})).toBeVisible()
 await expect(page.getByText('结果不明，未自动重试。',{exact:false})).toBeVisible()
 expect(requests.find(x=>x.path.endsWith('/test'))?.data).toEqual({receiver:'demo-reading',variables:{name:'示例'}})
 expect(requests.filter(x=>x.path.endsWith('/test'))).toHaveLength(1)
 await page.getByRole('button',{name:'关闭',exact:true}).click()
 await template.getByRole('button',{name:'详情',exact:true}).click()
 await page.getByRole('button',{name:'追踪',exact:true}).click();await expect(page.getByRole('heading',{name:/阶段分布/})).toBeVisible();await expect(page.getByRole('progressbar')).toHaveCount(4)
 await snap('18-template-trace');await page.locator('#analytics-stage').selectOption('UNKNOWN');await expect(page.getByText('fixture-001',{exact:true})).toHaveCount(0)
 await nav('用户追踪');await page.locator('#analytics-term').fill('reader@example.test');await page.getByRole('button',{name:'查询追踪',exact:true}).click();await expect(page.getByRole('progressbar')).toHaveCount(4)
 await nav('短信追踪');await expect(page.getByText('暂不提供短信追踪')).toBeVisible();expect(requests.some(x=>x.path==='/traces/sms')).toBe(false)
 await nav('消息模板');await template.getByRole('button',{name:'复制',exact:true}).click();await expect(page.getByRole('heading',{name:/订阅提醒（副本）/})).toBeVisible()
 await page.getByRole('button',{name:'返回列表',exact:true}).click();await page.getByRole('row').filter({hasText:'订阅提醒（副本）'}).getByRole('button',{name:'撤回',exact:true}).click()
 await expect(page.getByRole('row').filter({hasText:'订阅提醒（副本）'})).toContainText('已撤回')
 await page.getByRole('checkbox',{name:'选择全部可见模板'}).check();await page.getByRole('button',{name:'批量删除',exact:true}).click()
 await expect(page.getByText('没有匹配的模板')).toBeVisible()
 expect(requests.some(x=>x.path==='/templates/batch-delete'&&x.method==='POST')).toBe(true)
 expect(requests.filter(x=>x.path.endsWith('/trigger'))).toHaveLength(1)
})
