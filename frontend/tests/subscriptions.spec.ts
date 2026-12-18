import {expect,test} from '@playwright/test'
test('outbox distinguishes Kafka, unknown and rejected; requeue is explicit and never offered for unknown',async({page})=>{
 let retries=0,queries=0,unknownPosts=0
 const rows=['UNKNOWN','REJECTED','KAFKA_ACCEPTED'].map((state,i)=>({messageId:'outbox-'+i,subscriptionId:8,mode:'REALTIME',channel:'EMAIL',receiver:'reader@example.test',state,dueMs:1234,createdMs:1234,itemCount:1,attempts:1}))
 await page.route('**/api/manage/rss/deliveries*',r=>r.fulfill({json:rows}))
 await page.route('**/api/manage/rss/deliveries/*/retry',r=>{if(r.request().url().includes('/outbox-1/')){retries++;rows[1].state='PENDING'}else unknownPosts++;return r.fulfill({json:rows[1]})})
 await page.route('**/local/trace/query',r=>{queries++;return r.fulfill({json:{evidence:'NO_VISIBLE_RECORDS',attempts:[]}})})
 page.on('dialog',d=>d.accept())
 await page.goto('/');await page.getByRole('navigation').getByRole('button',{name:'订阅投递'}).click()
 const row=(msg:string)=>page.getByRole('row').filter({hasText:msg})
 await expect(row('outbox-0')).toContainText('提交结果未知');await expect(row('outbox-0').getByRole('button',{name:'重新排队'})).toHaveCount(0)
 await expect(row('outbox-2')).toContainText('Kafka 已受理');await expect(row('outbox-2').getByRole('button',{name:'重新排队'})).toHaveCount(0)
 await row('outbox-1').getByRole('button',{name:'重新排队'}).click();await expect(row('outbox-1')).toContainText('等待投递')
 await row('outbox-0').getByRole('button',{name:'查本实例证据'}).click();await expect(page.getByText('暂未观察到记录',{exact:false})).toBeVisible()
 expect([retries,queries,unknownPosts]).toEqual([1,1,0])
})
test('subscription screen shows unavailable sources without inventing success or accepting URL input',async({page})=>{
 await page.route('**/api/manage/rss/subscriptions',r=>r.fulfill({json:[]}))
 await page.route('**/api/manage/rss/sources',r=>r.fulfill({status:503,json:{message:'来源配置暂不可用'}}))
 await page.goto('/');await page.getByRole('navigation').getByRole('button',{name:'订阅规则'}).click()
 await expect(page.getByRole('alert')).toContainText('来源配置暂不可用');await expect(page.getByRole('button',{name:'新建规则'})).toBeDisabled()
})
test('numeric subscription ID can filter deliveries and the blank ID clears the filter',async({page})=>{
 let params:string[]=[]
 await page.route('**/api/manage/rss/deliveries*',r=>{
  const id=new URL(r.request().url()).searchParams.get('subscriptionId')
  params.push(id??'')
  return r.fulfill({json:id==='8'?[{messageId:'filtered-outbox',subscriptionId:8,mode:'REALTIME',channel:'EMAIL',receiver:'reader@example.test',state:'KAFKA_ACCEPTED',dueMs:1234,createdMs:1234,itemCount:1,attempts:1}]:[]})
 })
 await page.goto('/');await page.getByRole('navigation').getByRole('button',{name:'订阅投递'}).click()
 const input=page.getByLabel('订阅规则 ID'), search=page.getByRole('button',{name:'查询投递'})
 await input.fill('8');await search.click();await expect(page.getByText('filtered-outbox',{exact:true})).toBeVisible()
 await input.clear();await search.click();await expect(page.getByText('filtered-outbox',{exact:true})).toHaveCount(0)
 expect(params).toEqual(['','8',''])
})
