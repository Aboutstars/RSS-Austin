import {expect,test} from '@playwright/test'
import {mkdir} from 'node:fs/promises'
import {dirname} from 'node:path'
const origin=process.env.RSS_ACTUAL_ORIGIN
test.skip(!origin,'Requires a running disposable Spring application (no intercepted requests).')
test('live RSS page renders its same-origin Spring source and item responses',async({page})=>{
 const base=new URL(origin!).origin
 expect(['127.0.0.1','localhost','[::1]']).toContain(new URL(base).hostname)
 const source=process.env.RSS_LIVE_SOURCE, title=process.env.RSS_LIVE_ITEM
 const outOfScope:string[]=[]
 page.on('request',r=>{const url=new URL(r.url());if(url.origin!==base||r.method()!=='GET')outOfScope.push(r.method()+' '+url.pathname)})
 await page.goto(base+'/')
 const catalogResponse=page.waitForResponse(r=>new URL(r.url()).pathname==='/api/manage/rss/sources')
 const itemResponse=source?page.waitForResponse(r=>{const u=new URL(r.url());return u.pathname==='/api/manage/rss/items'&&u.searchParams.get('sourceId')===source}):undefined
 await page.getByRole('navigation').getByRole('button',{name:'RSS 采集'}).click()
 const res=await catalogResponse
 expect(res.status()).toBe(200)
 const snap=await res.json()
 expect(typeof snap.enabled).toBe('boolean')
 if(source){
  expect(snap.sources.map((x:{id:string})=>x.id)).toContain(source)
  const button=page.locator('.source-choice').filter({has:page.getByText(source,{exact:true})})
  if(await button.getAttribute('aria-pressed')!=='true')await button.click()
  const itemRes=await itemResponse!
  expect(itemRes.status()).toBe(200)
  const rows=await itemRes.json();expect(Array.isArray(rows)).toBe(true)
  if(title){
   expect(rows.some((row:{title:string})=>row.title===title)).toBe(true)
   await expect(page.getByRole('heading',{name:title,exact:true})).toBeVisible()
  }else if(rows.length)await expect(page.locator('ol.items li')).toHaveCount(rows.length)
  else await expect(page.getByText('此源暂未查询到入库条目')).toBeVisible()
 }else if(snap.sources.length)await expect(page.locator('.source-choice')).toHaveCount(snap.sources.length)
 else await expect(page.getByText('当前没有已配置的订阅源')).toBeVisible()
 expect(outOfScope).toEqual([])
 if(process.env.RSS_LIVE_SCREENSHOT){await mkdir(dirname(process.env.RSS_LIVE_SCREENSHOT),{recursive:true});await page.screenshot({path:process.env.RSS_LIVE_SCREENSHOT,fullPage:true})}
 console.log('RSS UI ↔ Spring verified (no intercepted responses): sources='+snap.sources.length+'; selected='+(source||'(catalog only)')+'; specific DB row asserted='+Boolean(title&&source))
})
