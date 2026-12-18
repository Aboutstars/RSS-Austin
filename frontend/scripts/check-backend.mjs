// Invoked only by the isolated QQ/Feishu Java integration fixtures.
import assert from 'node:assert/strict'
import { mkdir } from 'node:fs/promises'
import { fileURLToPath } from 'node:url'
import { chromium, expect } from '@playwright/test'

const [origin, channel, recipient] = process.argv.slice(2)
assert.match(origin ?? '', /^http:\/\/127\.0\.0\.1:[1-9]\d{0,4}$/)
assert.ok(['EMAIL', 'FEISHU'].includes(channel))
const mail = channel === 'EMAIL'
const path = mail ? '/send' : '/send/feishu'
const field = mail ? 'receiver' : 'targetAlias'
const id = 'browser-local-' + channel.toLowerCase()
const screenshots = new URL('../artifacts/acceptance/backend/', import.meta.url)
await mkdir(screenshots, { recursive: true })
const browser = await chromium.launch({ executablePath: process.env.CHROMIUM_PATH || undefined })
try {
  const page = await browser.newPage({ viewport: { width: 1440, height: 1000 }, locale: 'zh-CN' })
  const posts = [], faults = []
  page.on('pageerror', error => faults.push(error.message))
  page.on('dialog', dialog => dialog.accept())
  await page.route('**/*', route => {
    const request = route.request()
    const url = new URL(request.url())
    if (url.origin !== origin) {
      faults.push('Unexpected origin: ' + url.origin)
      return route.abort()
    }
    if (request.method() === 'POST') posts.push([url.pathname, request.postDataJSON().messageId])
    return route.continue()
  })
  await page.goto(origin)
  await page.getByRole('navigation').getByRole('button', { name: '发送消息', exact: true }).click()
  const submit = page.getByRole('button', { name: '提交到本机后端', exact: true })
  const selectTarget = value => mail ? page.locator('#receiver').fill(value) : page.locator('#targetAlias').selectOption(value)
  const send = async (status) => {
    const response = page.waitForResponse(r => r.url() === origin + path && r.request().method() === 'POST')
    await submit.click()
    const result = await response
    assert.equal(result.status(), status)
    const body = await result.json()
    assert.equal(body.status, status === 202 ? 'ACCEPTED' : 'INVALID_REQUEST')
    assert.equal(result.request().headers().origin, origin)
    return body
  }
  await page.locator('#messageId').fill(id)
  if (mail) {
    await page.locator('#subject').fill('离线浏览器验收')
    await page.locator('#body').fill('本地协议夹具，不外发。')
  } else await page.locator('#text').fill('本地协议夹具，不外发。')
  await selectTarget(mail ? 'not-on-list@example.invalid' : 'unlisted-group')
  assert.equal((await send(400)).field, field)
  await expect(page.locator('#' + field)).toBeFocused()
  await selectTarget(recipient)
  assert.equal((await send(202)).messageId, id)
  await expect(page.getByText('Kafka 已受理', { exact: true })).toBeVisible()
  const received = mail ? 'SMTP 服务已受理' : '飞书接口已受理'
  await expect(page.getByText(received, { exact: true })).toHaveCount(0)
  await page.getByRole('button', { name: '按原 ID 查询' }).click()
  await expect(page.locator('#qid')).toHaveValue(id)
  async function query() {
    const pending = page.waitForResponse(r => r.url() === origin + '/local/trace/query' && r.request().method() === 'POST')
    await page.getByRole('button', { name: '查询追踪' }).click()
    const result = await pending
    assert.equal(result.status(), 200, 'Same-origin trace response')
    const snapshot = await result.json()
    await expect(page.getByRole('button', { name: '查询追踪' })).toBeEnabled()
    return snapshot
  }
  const node = text => page.locator('.node').getByText(text, { exact: true })
  await expect.poll(async () => {
    const evidence = await query()
    return evidence.attempts.flatMap(a => a.nodes).filter(n => n.stage==='CHANNEL').map(n=>n.status)
  }, { timeout: 12000 }).toContain(mail ? 'SMTP_ACCEPTED' : 'FEISHU_ACCEPTED')
  await expect(node(received)).toBeVisible()
  await expect(node('结果写回完成')).toBeVisible()
  await expect(page.locator('.attempt').getByText('消费尝试', { exact: true })).toHaveCount(1)
  await page.getByRole('navigation').getByRole('button', { name: '发送消息', exact: true }).click()
  assert.equal((await send(202)).messageId, id)
  await page.getByRole('button', { name: '按原 ID 查询' }).click()
  await expect.poll(async () => {
    const evidence = await query()
    return evidence.attempts.flatMap(a => a.nodes).filter(n => n.stage==='RULE').map(n=>n.status)
  }, { timeout: 12000 }).toContain('COMPLETED_REPLAY')
  await expect(node('幂等重放')).toBeVisible()
  await expect(node(received)).toHaveCount(1)
  await expect(page.locator('.attempt').getByText('消费尝试', { exact: true })).toHaveCount(2)
  await page.screenshot({ path: fileURLToPath(new URL(channel.toLowerCase() + '-trace.png', screenshots)), fullPage: true })
  assert.deepEqual(posts.filter(([route]) => route !== '/local/trace/query'), [[path, id], [path, id], [path, id]])
  assert.deepEqual(faults, [])
  console.log(`${channel}: browser 400 → 202 → channel and writeback evidence → replay; same origin ${origin}`)
} finally {
  await browser.close()
}
