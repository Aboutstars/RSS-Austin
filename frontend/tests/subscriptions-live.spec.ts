import {expect,test} from '@playwright/test'
const origin=process.env.RSS_ACTUAL_ORIGIN, source=process.env.RSS_LIVE_SOURCE
test.skip(!origin||!source,'Requires an isolated Spring instance and a known configured source.')
test('real subscription rule lifecycle and durable outbox read',async({page})=>{
 const base=new URL(origin!).origin
 expect(['127.0.0.1','localhost','[::1]']).toContain(new URL(base).hostname)
 // Only write this test's inactive/synthetic subscription; the unique keyword must not match the feed fixture.
 const token='e2e-'+Date.now()+'-'+Math.random().toString(36).slice(2,7), name='验收 '+token
 const unsafe:string[]=[]
 page.on('request',r=>{const u=new URL(r.url());if(u.origin!==base||(!['GET','HEAD'].includes(r.method())&&!/^\/api\/manage\/rss\/subscriptions(?:\/\d+)?$/.test(u.pathname)))unsafe.push(r.method()+' '+u.pathname)})
 page.on('dialog',d=>d.accept())
 const nav=(n:string)=>page.getByRole('navigation').getByRole('button',{name:n,exact:true}).click()
 let id:number|undefined
 try{
  await page.goto(base);await nav('订阅规则')
  await page.getByRole('button',{name:'新建规则'}).click()
  await page.getByLabel('规则名称').fill(name);await page.getByLabel('订阅源',{exact:true}).selectOption(source!)
  await page.getByLabel('匹配关键词').fill('unmatched-'+token);await page.getByLabel('单个接收邮箱').fill(token+'@example.test')
  const post=page.waitForResponse(r=>r.request().method()==='POST'&&new URL(r.url()).pathname==='/api/manage/rss/subscriptions')
  await page.getByRole('button',{name:'保存订阅规则'}).click()
  const res=await post;expect(res.ok()).toBe(true);const stored=await res.json();expect(stored.name).toBe(name);id=stored.id
  const row=page.getByRole('row').filter({hasText:name})
  await expect(row).toContainText('已启用')
  await row.getByRole('button',{name:'编辑'}).click()
  await page.getByLabel('投递模式').selectOption('DAILY');await page.getByLabel('夜间免打扰',{exact:false}).check()
  await page.getByRole('button',{name:'保存订阅规则'}).click();await expect(row).toContainText('每日汇总')
  await row.getByRole('button',{name:'暂停'}).click();await expect(row).toContainText('已暂停')
  await row.getByRole('button',{name:'启用'}).click();await expect(row).toContainText('已启用')
  await row.getByRole('button',{name:'删除'}).click();await expect(row).toHaveCount(0);id=undefined
  const resp=page.waitForResponse(r=>new URL(r.url()).pathname==='/api/manage/rss/deliveries'&&r.request().method()==='GET')
  await nav('订阅投递');expect((await resp).status()).toBe(200)
  let msg=process.env.RSS_LIVE_DELIVERY_ID
  if(msg){
   if(process.env.RSS_LIVE_DELIVERY_SUBSCRIPTION){await page.getByLabel('订阅规则 ID').fill(process.env.RSS_LIVE_DELIVERY_SUBSCRIPTION);await page.getByRole('button',{name:'查询投递'}).click()}
   await expect(page.getByRole('row').filter({hasText:msg})).toBeVisible()
  }
  expect(unsafe).toEqual([])
  console.log('Real subscription create/edit/pause/reactivate/delete and outbox query verified; specific delivery asserted='+Boolean(msg))
 }finally{if(typeof id==='number')await page.request.delete(base+'/api/manage/rss/subscriptions/'+id)}
})
