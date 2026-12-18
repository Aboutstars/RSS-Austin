import {expect,test} from '@playwright/test'

const state=(id:string,status:string)=>({id,status,lastAttemptMs:1710000009999,lastSuccessMs:1710000000000,inserted:0,duplicates:0})
const item=(sourceId:string,title:string)=>({sourceId,itemHash:'demo-'+sourceId,title,link:null,summary:'已持久化的历史条目',publishedMs:null,collectedMs:1710000000000})
test('RSS read view separates disabled, absent, failed and invalid server results',async({page})=>{
 let step=0;const calls:string[]=[]
 await page.route('**/api/manage/rss/**',async route=>{
  const req=route.request(),url=new URL(req.url())
  expect(req.method()).toBe('GET');calls.push(url.pathname)
  if(url.pathname.endsWith('/sources')){
   if(step===0)return route.fulfill({json:{enabled:false,sources:[]}})
   if(step===1)return route.fulfill({json:{enabled:true,sources:[]}})
   if(step===2)return route.fulfill({json:{enabled:true,sources:[state('manual','FAILED'),state('new','UNSEEN')]}})
   return route.fulfill({status:503,json:{error:'服务临时不可用'}})
  }
  if(url.searchParams.get('sourceId')==='manual')return route.fulfill({json:[item('manual','归档版本 A')]})
  // An incompatible response must not be labelled a successful empty lookup.
  return route.fulfill({json:[item('wrong','来自其他源的条目')]})
 })
 await page.goto('/')
 await page.getByRole('navigation').getByRole('button',{name:'RSS 采集'}).click()
 await expect(page.getByText('采集未启用。',{exact:false})).toBeVisible()
 await expect(page.getByText('当前没有已配置的订阅源')).toBeVisible()
 step++;await page.getByRole('button',{name:'刷新视图'}).click()
 await expect(page.getByText('当前没有已配置的订阅源')).toBeVisible()
 await expect(page.getByText('采集未启用。',{exact:false})).toHaveCount(0)
 expect(calls.some(x=>x.endsWith('/items'))).toBe(false)
 step++;await page.getByRole('button',{name:'刷新视图'}).click()
 await expect(page.getByRole('button',{name:/manual.*采集失败/})).toBeVisible()
 await expect(page.getByText('最近采集未成功。',{exact:false})).toBeVisible()
 await expect(page.getByRole('heading',{name:'归档版本 A'})).toBeVisible()
 await page.getByRole('button',{name:/new.*尚未采集/}).click()
 await expect(page.getByText('条目查询不可用：',{exact:false})).toBeVisible()
 await expect(page.getByRole('heading',{name:'归档版本 A'})).toHaveCount(0)
 await expect(page.getByText('来自其他源的条目')).toHaveCount(0)
 step++;await page.getByRole('button',{name:'刷新视图'}).click()
 await expect(page.getByRole('alert').filter({hasText:'订阅源列表不可用'})).toBeVisible()
 await expect(page.getByText('当前没有已配置的订阅源')).toHaveCount(0)
})
test('a delayed item query cannot overwrite the newly selected source',async({page})=>{
 let firstStarted!:()=>void,release!:()=>void
 const started=new Promise<void>(resolve=>firstStarted=resolve),wait=new Promise<void>(resolve=>release=resolve)
 await page.route('**/api/manage/rss/**',async route=>{
  const url=new URL(route.request().url())
  if(url.pathname.endsWith('/sources'))return route.fulfill({json:{enabled:true,sources:[state('a','OK'),state('b','OK')]}})
  const id=url.searchParams.get('sourceId')!
  if(id==='a'){firstStarted();await wait}
  return route.fulfill({json:[item(id,'条目 '+id)]})
 })
 await page.goto('/')
 await page.getByRole('navigation').getByRole('button',{name:'RSS 采集'}).click();await started
 await expect(page.getByText('正在读取条目…')).toBeVisible()
 await page.getByRole('button',{name:/^b.*采集成功/}).click()
 await expect(page.getByRole('heading',{name:'条目 b'})).toBeVisible()
 const oldResponse=page.waitForResponse(r=>r.url().includes('/rss/items?sourceId=a'))
 release();await oldResponse
 await expect(page.getByRole('heading',{name:'条目 b'})).toBeVisible()
 await expect(page.getByRole('heading',{name:'条目 a'})).toHaveCount(0)
})
