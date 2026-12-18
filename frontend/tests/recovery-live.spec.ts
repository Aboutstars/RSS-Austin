import {expect,test} from '@playwright/test'
const origin=process.env.RSS_ACTUAL_ORIGIN,templateId=process.env.RSS_LIVE_RECOVERY_TEMPLATE,runKey=process.env.RSS_LIVE_RECOVERY_RUN
test.skip(!origin||!templateId||!runKey,'Requires a known durable template run and a live Admin client.')
test('real recovery desk reads schedule reconciliation and original batch rows',async({page})=>{
 const base=new URL(origin!).origin;expect(['localhost','127.0.0.1','[::1]']).toContain(new URL(base).hostname)
 const bad:string[]=[];page.on('request',r=>{if(new URL(r.url()).origin!==base||r.method()!=='GET')bad.push(r.method())})
 await page.goto(base)
 const audit=page.waitForResponse(r=>new URL(r.url()).pathname==='/api/manage/recovery/schedules')
 await page.getByRole('navigation').getByRole('button',{name:'运行恢复'}).click()
 expect((await audit).status()).toBe(200)
 await page.getByLabel('定时模板 ID').fill(templateId!);await page.getByRole('button',{name:'查询批次'}).click()
 const key=page.getByRole('row').filter({hasText:runKey!})
 const q=page.waitForResponse(r=>new URL(r.url()).pathname.endsWith('/runs/'+encodeURIComponent(runKey!)))
 await key.getByRole('button',{name:'查看行'}).click()
 const res=await q;expect(res.status()).toBe(200)
 const data=await res.json();expect(data.length).toBeGreaterThan(0)
 await expect(page.getByText(data[0].messageId,{exact:true})).toBeVisible()
 expect(bad).toEqual([])
})
