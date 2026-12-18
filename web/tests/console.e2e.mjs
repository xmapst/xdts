import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import process from 'node:process'
import { randomUUID } from 'node:crypto'
import { test } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { chromium } from 'playwright'

// Requires a fresh disposable MySQL service; never use a deployment config.
test('embedded console: login, node relay policy, pipeline restart, reload, logout', { timeout: 60000 }, async t => {
  const port = Number(process.env.XDTS_TEST_MYSQL_PORT)
  assert.ok(Number.isInteger(port) && port > 0 && port <= 65535, 'set XDTS_TEST_MYSQL_PORT')
  const dir = await mkdtemp(join(tmpdir(), 'xdts-browser-'))
  const password = 'Test!' + randomUUID()
  const url = 'http://127.0.0.1:18083'
  const dsn = `integration:${process.env.XDTS_TEST_MYSQL_PASSWORD}@tcp(127.0.0.1:${port})/xdts_test?parseTime=true`
  await writeFile(join(dir, 'manager.yaml'), `apiVersion: core.mysql.xdts.io/v1alpha1
kind: ManagerConfiguration
spec:
  p2p:
    listen: '127.0.0.1:18084'
    advertise: 'tls://127.0.0.1:18084'
  manager:
    listen: '127.0.0.1:18083'
    adminUsername: admin
    adminPassword: ${JSON.stringify(password)}
    schemaDSN: ${JSON.stringify(dsn)}
`, { mode: 0o600 })
  const child = spawn(resolve(process.env.XDTS_TEST_BINARY || '../bin/xdts'), ['manager'], {
    cwd: dir, stdio: ['ignore', 'inherit', 'inherit'],
  })
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null && child.pid) {
      const done = once(child, 'exit')
      child.kill('SIGTERM')
      await done
    }
    await rm(dir, { recursive: true, force: true })
  })
  const browser = await chromium.launch({ channel: process.env.XDTS_TEST_CHROME_CHANNEL || undefined })
  t.after(() => browser.close())
  const page = await browser.newPage()
  page.setDefaultTimeout(10000)
  const errors = []
  page.on('pageerror', e => errors.push(e.message))
  page.on('response', response => {
    if (response.status() >= 400 && response.status() !== 401) errors.push(`${response.status()} ${new globalThis.URL(response.url()).pathname}`)
  })
  // Static files are served before the Manager owns its state and accepts login.
  const ready = () => globalThis.fetch(`${url}/readyz`).then(r => r.ok, () => false)
  for (let i = 0; i < 200 && !(await ready()); i++) {
    assert.equal(child.exitCode, null, 'manager stopped')
    await delay(100)
  }
  assert.ok(await ready(), 'manager not ready for API requests')
  await page.goto(url, { waitUntil: 'domcontentloaded' })
  const login = page.getByRole('heading', { name: '登录控制台' })
  await login.waitFor()
  await page.locator('#username').fill('admin')
  await page.locator('#password').fill(password)
  await page.getByRole('button', { name: '登录', exact: true }).click()
  const logout = page.getByRole('button', { name: '退出登录' })
  await logout.waitFor()
  await page.getByText('实时更新', { exact: true }).first().waitFor()

  async function create(resource, data) {
    const response = await page.request.post(`${url}/api/${resource}`, {
      headers: { 'X-XDTS-Request': '1' }, data,
    })
    assert.ok(response.ok(), `${resource}: ${response.status()} ${await response.text()}`)
    return response.json()
  }
  const select = await create('nodes', { name: '采集端', enabled: true, listen: ':2088', advertise: 'tls://select:2088' })
  const load = await create('nodes', { name: '装载端', enabled: true, listen: ':2088', advertise: 'tls://load:2088' })
  await create('nodes', { name: '专用中继', enabled: true, listen: ':2088', advertise: 'tls://relay:2088' })
  const editNode = async () => {
    await page.getByRole('button', { name: '更多操作 · 采集端' }).click()
    await page.getByRole('button', { name: '编辑', exact: true }).click()
    const dialog = page.getByRole('dialog', { name: '编辑 节点管理', exact: true })
    await dialog.getByText('高级设置', { exact: true }).click()
    return dialog
  }
  await page.goto(`${url}/#/nodes`, { waitUntil: 'domcontentloaded' })
  const nodeEditor = await editNode()
  const policy = nodeEditor.getByLabel('中继策略', { exact: true })
  const relays = nodeEditor.getByRole('group', { name: '指定的专用中继' })
  assert.equal(await policy.inputValue(), 'auto')
  assert.equal(await relays.isVisible(), false)
  await policy.selectOption('required')
  await nodeEditor.getByRole('button', { name: '保存', exact: true }).click()
  await nodeEditor.getByText('请至少选择一个中继节点。', { exact: true }).waitFor()
  assert.equal(await relays.getByRole('checkbox', { name: '采集端' }).count(), 0)
  await relays.getByRole('checkbox', { name: '专用中继' }).check()
  await nodeEditor.getByRole('button', { name: '保存', exact: true }).click()
  await nodeEditor.waitFor({ state: 'hidden' })
  await page.reload({ waitUntil: 'domcontentloaded' })
  await editNode()
  assert.equal(await policy.inputValue(), 'required')
  assert.equal(await relays.getByRole('checkbox', { name: '专用中继' }).isChecked(), true)
  await policy.selectOption('auto')
  assert.equal(await relays.isVisible(), false)
  const nodeSaved = page.waitForResponse(response => new globalThis.URL(response.url()).pathname === `/api/nodes/${select.id}/update` && response.request().method() === 'POST')
  await nodeEditor.getByRole('button', { name: '保存', exact: true }).click()
  const updatedNode = await nodeSaved
  assert.equal(updatedNode.status(), 200)
  assert.deepEqual(updatedNode.request().postDataJSON().relays, [])
  await nodeEditor.waitFor({ state: 'hidden' })

  const source = await create('sources', { name: '源库', host: 'source', port: 3306, node_id: select.id, username: 'sync' })
  const target = await create('sources', { name: '目标库', host: 'target', port: 3306, node_id: load.id, username: 'sync' })
  const channel = await create('channels', { name: '重启测试', status: 'STOP', sync_mode: 'ROW', sync_consistency: 'BASE' })
  const table = { schema: 'workload', name: 'events' }
  const mapping = await create('mappings', { name: '事件', column_mode: 'INCLUDE', source_table: table, target_table: table })
  const pipeline = await create('pipelines', {
    name: '事件同步', channel_id: channel.id, source_id: source.id, target_id: target.id, mapping_ids: [mapping.id],
    parameters: { selector_mode: 'BINLOG', server_id: 741, parallelism: 1, batch_size: 100, poll_interval_ms: 100, retry_limit: 3, conflict_policy: 'UPSERT' },
  })
  await page.goto(`${url}/#/pipelines`, { waitUntil: 'domcontentloaded' })
  await page.getByRole('button', { name: '更多操作 · 事件同步' }).click()
  await page.getByRole('button', { name: '重启节点任务', exact: true }).click()
  const editor = page.getByRole('dialog', { name: '重启节点任务', exact: true })
  const node = editor.getByLabel('执行节点')
  await node.waitFor()
  assert.deepEqual(new Set(await node.locator('option').allTextContents()), new Set(['请选择一个节点', '采集端（采集、抽取）', '装载端（装载）']))
  const review = editor.getByRole('button', { name: '核对重启节点任务' })
  assert.equal(await review.isEnabled(), false)
  await node.selectOption(load.id)
  await review.click()
  const confirmation = page.getByRole('dialog', { name: '确认重启节点任务', exact: true })
  await confirmation.getByText('装载端（装载）', { exact: true }).waitFor()
  const command = page.waitForResponse(response => new globalThis.URL(response.url()).pathname.endsWith('/commands') && response.request().method() === 'POST')
  await confirmation.getByRole('button', { name: '确认重启节点任务' }).click()
  const submitted = await command
  assert.equal(new globalThis.URL(submitted.url()).pathname, `/api/nodes/${load.id}/commands`)
  assert.equal(submitted.status(), 202)
  assert.deepEqual(submitted.request().postDataJSON(), { action: 'restart', pipeline_id: pipeline.id, source_id: '' })
  await confirmation.waitFor({ state: 'hidden' })

  await page.reload({ waitUntil: 'domcontentloaded' })
  await logout.click()
  await login.waitFor()
  await page.reload({ waitUntil: 'domcontentloaded' })
  await login.waitFor()
  assert.deepEqual(errors, [])
})
