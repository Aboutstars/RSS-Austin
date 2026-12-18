import {test,expect} from '@playwright/test'
const origin=process.env.RSS_ACTUAL_ORIGIN
test.skip(!origin,'Requires disposable Spring + local DB; never runs by default.')
test('real Spring same-origin admin CRUD and trace without outbound calls',async({page})=>{
 const u=new URL(origin!)
 expect(['127.0.0.1','localhost','[::1]']).toContain(u.hostname)
 const title='Local E2E '+Date.now()
 const observed:{method:string;path:string;status:number}[]=[]
 const forbidden:string[]=[]
 await page.route('**/*',async r=>{
  const url=new URL(r.request().url())
  const method=r.request().method(),path=url.pathname
  if(url.origin!==u.origin||(/(?:\/test|\/start|\/trigger|\/recall|\/stop)$/.test(path))||path.startsWith('/send')||(!['GET','HEAD'].includes(method)&&!/^\/api\/manage\/(?:accounts|templates)(?:\/\d+)?$/.test(path))){forbidden.push(method+' '+url.pathname);return r.abort()}
  return r.continue()
 })
 page.on('response',r=>{const path=new URL(r.url()).pathname;if(path.startsWith('/api/manage/'))observed.push({method:r.request().method(),path,status:r.status()})})
 page.on('dialog',d=>d.accept())
 const nav=(name:string)=>page.getByRole('navigation').getByRole('button',{name,exact:true}).click()
 const attempt=()=>page.getByRole('row').filter({hasText:title+' 模板'})
 const account=()=>page.getByRole('row').filter({hasText:title+' 账号'})
 await page.goto(u.origin+'/')
 await nav('账号管理');await page.getByRole('button',{name:'新建账号'}).click();await page.locator('#account-name').fill(title+' 账号');await page.getByRole('button',{name:'保存账号'}).click()
 await expect(account()).toBeVisible()
 await account().getByRole('button',{name:'详情'}).click();await expect(page.getByRole('heading',{name:title+' 账号',exact:true})).toBeVisible()
 await page.getByRole('button',{name:'编辑账号'}).click();await page.locator('#account-name').fill(title+' 账号（二版）');await page.getByRole('button',{name:'保存账号'}).click();await expect(account()).toContainText('二版')
 await nav('消息模板');await page.getByRole('button',{name:'新建模板'}).click();await page.locator('#mt-name').fill(title+' 模板');await page.locator('#mt-owner').fill('Offline E2E')
 await page.locator('#mt-account').selectOption({label:title+' 账号（二版） · qq-smtp'})
 await page.locator('#mt-subject').fill('测试模板，不发送');await page.locator('#mt-body').fill('你好，{$name}。')
 await page.getByRole('button',{name:'保存模板'}).click();await expect(attempt()).toBeVisible()
 await attempt().getByRole('button',{name:'详情'}).click();await page.getByRole('button',{name:'编辑模板'}).click();await page.locator('#mt-body').fill('二版，仍然不发送，{$name}。')
 await page.getByRole('button',{name:'保存模板'}).click();await attempt().getByRole('button',{name:'详情'}).click();await expect(page.getByText('二版，仍然不发送，{$name}。')).toBeVisible()
 await page.getByRole('button',{name:'追踪',exact:true}).click()
 await expect(page.getByText('此条件下暂无观测记录')).toBeVisible()
 await expect(page.getByText('没有可用的渠道证据')).toBeVisible()
 await nav('用户追踪');await page.locator('#analytics-term').fill('not-sent@example.test');await page.getByRole('button',{name:'查询追踪',exact:true}).click();await expect(page.getByText('此条件下暂无观测记录')).toBeVisible()
 await nav('消息模板');await attempt().getByRole('button',{name:'删除',exact:true}).click();await expect(attempt()).toHaveCount(0)
 await nav('账号管理');await account().getByRole('button',{name:'删除',exact:true}).click();await expect(account()).toHaveCount(0)
 expect(forbidden).toEqual([]);expect(observed.filter(x=>x.path==='/api/manage/traces/template'&&x.status===200)).toHaveLength(1)
 expect(observed.filter(x=>x.path==='/api/manage/traces/user'&&x.status===200)).toHaveLength(1)
 for(const suffix of ['accounts','templates']){
  expect(observed.some(x=>x.path==='/api/manage/'+suffix&&x.method==='POST'&&x.status===200)).toBe(true)
  expect(observed.some(x=>x.path.startsWith('/api/manage/'+suffix+'/')&&x.method==='PUT'&&x.status===200)).toBe(true)
  expect(observed.some(x=>x.path.startsWith('/api/manage/'+suffix+'/')&&x.method==='DELETE'&&x.status===204)).toBe(true)
 }
 console.log('Actual Spring UI/API verified: account/template create, read, edit, delete; template and user tracing empty on the untouched test messages. No send, trigger, start or external route.')
})
