import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { chromium, firefox } from 'playwright'
import { controlWorkerClock } from '../../browser/test/worker-clock.mjs'

export async function verifyOfflineFares(root, disconnect) {
  const browser = process.env.REDDB_DOCS_TEST_BROWSER === 'firefox' ? firefox : chromium
  const lab = new URL('types/flight-fares/', root).href
  const profile = await mkdtemp(join(tmpdir(), 'reddb-fare-offline-'))
  let context
  try {
    context = await browser.launchPersistentContext(profile, { headless: true })
    const first = await context.newPage()
    await first.goto(lab)
    await first.getByRole('button', { name: 'Load daily quotes' }).click()
    await first.getByRole('button', { name: 'Create local database' }).click()
    await first.locator('[data-native-values=fareHistory]').getByRole('slider').waitFor({ timeout: 120000 })
    await first.evaluate(async root => {
      const engine = await import(new URL('browser/docs-engine.js', root))
      await engine.query("INSERT INTO fare_ticks (metric, value, timestamp) VALUES ('GIG-LHR',81525,1780876800000000001)")
    }, root)
    await first.waitForFunction(() => navigator.serviceWorker.controller?.scriptURL.endsWith('/fare-api-worker.js'), undefined, { timeout: 120000 })
    await context.close()
    context = undefined

    await disconnect(async () => {
      context = await browser.launchPersistentContext(profile, { headless: true, offline: true })
      const page = await context.newPage()
      const navigation = await page.goto(lab)
      assert.equal(navigation.fromServiceWorker(), true)
      await page.locator('[data-example=fareHistory] [data-run]').click()
      const drawer = page.getByRole('dialog', { name: 'Data explorer' })
      await drawer.getByRole('region', { name: 'Fare history chart' }).locator('svg').first().waitFor({ timeout: 120000 })
      await drawer.locator('tbody tr').filter({ hasText: '2026-06-08' }).getByText('815.25', { exact: true }).waitFor()
      await drawer.getByRole('button', { name: 'Close explorer' }).click()
      const state = async (expected, button = 'Send GET') => {
        const [res] = await Promise.all([
          page.waitForResponse(r => r.url() === lab + 'api/latest-fare'),
          page.getByRole('button', { name: button }).click(),
        ])
        assert.equal(res.fromServiceWorker(), true)
        assert.equal(res.status(), 200)
        assert.equal(await res.headerValue('X-Fare-Cache'), expected)
        const body = await res.json()
        assert.equal(body.fare_cents, 81525)
        assert.equal(body.quoted_at_ns, '1780876800000000001')
        assert.equal(Boolean(await res.headerValue('Server-Timing')), expected === 'MISS')
        await drawer.getByText('200 · Cache ' + expected, { exact: false }).first().waitFor()
        await drawer.getByRole('button', { name: 'Close explorer' }).click()
      }
      const advance = await controlWorkerClock(page, 'fare-db-worker.js')
      await state('MISS')
      await advance(29_999)
      await state('HIT')
      const devtools = browser === chromium ? await context.newCDPSession(page) : undefined
      await devtools?.send('Page.setWebLifecycleState', { state: 'frozen' })
      await devtools?.send('Page.setWebLifecycleState', { state: 'active' })
      await advance(1)
      await state('MISS')
      await state('HIT')
      await state('MISS', 'Refresh from RedDB')
    })
  } finally {
    await context?.close()
    await rm(profile, { recursive: true, force: true })
  }
}
