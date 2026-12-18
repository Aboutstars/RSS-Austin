import {expect,test} from '@playwright/test'
test('recovery screen never treats unknown submissions as safe retries',async({page})=>{
 const mutations:string[]=[]
 let state='REJECTED'
 await page.route('**/api/manage/recovery/schedules',r=>r.fulfill({json:[{kind:'ORPHAN_JOB',templateId:null,jobId:82,executorParam:'97'}]}))
 await page.route('**/api/manage/templates/97/runs?*',r=>r.fulfill({json:[{templateId:97,runKey:'xxl-82-1',rows:2,createdMs:123456}]}))
 await page.route('**/api/manage/templates/97/runs/xxl-82-1',r=>r.fulfill({json:[{rowNo:1,messageId:'uncertain-msg',state:'UNKNOWN',attempts:1},{rowNo:2,messageId:'failed-msg',state,attempts:1}]}))
 await page.route('**/api/manage/templates/97/runs/xxl-82-1/rows/*/retry',r=>{mutations.push(r.request().url());state='KAFKA_ACCEPTED';return r.fulfill({json:{messageId:'failed-msg',status:state,detail:''}})})
 page.on('dialog',d=>d.accept());await page.goto('/')
 await page.getByRole('navigation').getByRole('button',{name:'运行恢复'}).click()
 await expect(page.getByText('孤立的调度任务')).toBeVisible()
 await page.getByLabel('定时模板 ID').fill('97');await page.getByRole('button',{name:'查询批次'}).click();await page.getByRole('button',{name:'查看行'}).click()
 const unknown=page.getByRole('row').filter({hasText:'uncertain-msg'});await expect(unknown).toContainText('核对证据，不重发');await expect(unknown.getByRole('button')).toHaveCount(0)
 await expect(page.getByRole('button',{name:'继续未尝试行'})).toBeDisabled()
 await page.getByRole('row').filter({hasText:'failed-msg'}).getByRole('button',{name:'重试此行'}).click()
 await expect(page.getByRole('row').filter({hasText:'failed-msg'})).toContainText('Kafka 已受理')
 expect(mutations).toHaveLength(1);expect(mutations[0]).toMatch(/\/rows\/2\/retry$/)
})
test('ambiguous orphans are read-only; uniquely matched candidate can be rebound explicitly',async({page})=>{
 let ambiguous=true,linked=false
 await page.route('**/api/manage/recovery/schedules',r=>r.fulfill({json:linked?[]:[
 {kind:'UNBOUND_TEMPLATE',templateId:97,jobId:null,executorParam:null},
 {kind:'ORPHAN_JOB',templateId:null,jobId:82,executorParam:'97'},
 ...(ambiguous?[{kind:'ORPHAN_JOB',templateId:null,jobId:83,executorParam:'97'}]:[])]}))
 await page.route('**/api/manage/recovery/schedules/97/bind/82',r=>{linked=true;return r.fulfill({status:204})})
 page.on('dialog',d=>d.accept());await page.goto('/');await page.getByRole('navigation').getByRole('button',{name:'运行恢复'}).click()
 await expect(page.getByText('孤立的调度任务')).toHaveCount(2)
 await expect(page.getByRole('button',{name:'关联任务',exact:false})).toHaveCount(0)
 ambiguous=false;await page.getByRole('button',{name:'刷新对账'}).click();await page.getByRole('button',{name:'关联任务 #82'}).click()
 await expect(page.getByText('本次未发现调度绑定差异')).toBeVisible()
})
