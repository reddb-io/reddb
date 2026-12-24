import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { once } from 'node:events'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { createServer } from 'node:http'
import { tmpdir } from 'node:os'
import { extname, join, resolve, sep } from 'node:path'
import { fileURLToPath } from 'node:url'
import { after, before, test } from 'node:test'
import { chromium, firefox } from 'playwright'
import { controlWorkerClock } from '../../browser/test/worker-clock.mjs'
import { createDatabaseImage } from '../scripts/prepare-flight-sample.ts'
import { migrateFlightModels } from '../src/flight-models.ts'
import { populateFlights } from '../src/flight-directory.ts'
import { flightDetailsQuery, flightLegs, flightQuery, flightResult } from '../src/docs-flights.ts'
import { collectionGroups, families } from '../../docs-site/catalog.mjs'
import { demoFlights, functionGroups } from '../../docs-site/functions.mjs'
import { verifyOfflineFares } from './fare-offline.mjs'
import { verifyCloudLogin } from './docs-cloud.mjs'

const collectionRoot = 'guide/collection-models/'
const collectionArticles = Object.values(collectionGroups).flat().filter(item => item.slug !== 'queues')
  .map(item => collectionRoot + item.slug + '/')
const root = process.env.REDDB_DOCS_TEST_DIR || fileURLToPath(new URL('../../../dist/docs/', import.meta.url))
let browser, server, url = process.env.REDDB_DOCS_TEST_URL
before(async () => {
  if (!url) {
    const types = { '.html': 'text/html', '.js': 'text/javascript', '.wasm': 'application/wasm', '.css': 'text/css', '.svg': 'image/svg+xml' }
    server = createServer(async (req, res) => {
      const path = new URL(req.url, 'http://localhost').pathname
      if (!path.startsWith('/reddb/') || path.split('/').some(part => part.startsWith('.'))) return res.writeHead(404).end()
      const target = resolve(root, path.slice(7) + (path.endsWith('/') ? 'index.html' : ''))
      if (!target.startsWith(resolve(root) + sep)) return res.writeHead(404).end()
      try {
        const body = await readFile(target)
        res.writeHead(200, { 'Content-Type': types[extname(target)] || 'application/octet-stream' }).end(body)
      } catch { res.writeHead(404).end() }
    })
    server.listen(0, '127.0.0.1')
    await once(server, 'listening')
    url = 'http://127.0.0.1:' + server.address().port + '/reddb/'
  }
  browser = await (process.env.REDDB_DOCS_TEST_BROWSER === 'firefox' ? firefox : chromium).launch()
})
after(async () => {
  await browser?.close()
  if (server) await new Promise(resolve => server.close(resolve))
})

test('Cloud sign-in confines inference to the authorized local sample', {
  skip: process.env.REDDB_DOCS_CLOUD !== '1' || Boolean(process.env.REDDB_DOCS_TEST_URL), timeout: 300000,
}, async () => verifyCloudLogin(browser, url))

async function finished(page, { createSample = true } = {}) {
  const dialog = page.getByRole('dialog', { name: 'Data explorer' })
  await dialog.waitFor()
  const ready = dialog.locator('[data-table-explorer], [data-graph-explorer], .json-document, .tool-error').first()
  if (createSample) {
    const create = dialog.getByRole('button', { name: 'Create local database' })
    // A restored sample can be scanning the full graph before the first result appears.
    await ready.or(create).first().waitFor({ timeout: 120000 })
    if (await create.isVisible()) await create.click()
  }
  // The first open restores the sample into the browser's private filesystem.
  await ready.waitFor({ timeout: 120000 })
  assert.deepEqual(await dialog.locator('.tool-error').allTextContents(), [])
  if (await dialog.locator('[data-graph-explorer], .json-document').count()) await dialog.getByRole('button', { name: 'Table view', exact: true }).click()
  await dialog.locator('[data-table-explorer]').waitFor()
}

test('a saved quote reopens after a full browser restart offline and expires from the native fare cache', { timeout: 300000 }, async () => {
  await verifyOfflineFares(url, async run => {
    if (!server) return run()
    const { port } = server.address()
    await new Promise((resolve, reject) => server.close(error => error ? reject(error) : resolve()))
    try { await run() }
    finally {
      server.listen(port, '127.0.0.1')
      await once(server, 'listening')
    }
  })
})
const cells = page => page.locator('[data-table-explorer] tbody tr').evaluateAll(rows =>
  rows.flatMap(row => [...row.querySelectorAll('td')].slice(1).map(td => td.textContent.trim())))
async function closeExplorer(page) {
  await page.getByRole('button', { name: 'Close explorer' }).click()
  await page.locator('dialog.explorer').waitFor({ state: 'hidden' })
}

test('every indexed result resolves to a published documentation section', async () => {
  const page = await browser.newPage()
  try {
    await page.goto(url)
    const { paths, failures, locations } = await page.evaluate(async root => {
      const origin = 'https://docs.reddb.io/'
      const robots = await (await fetch(new URL('robots.txt', root))).text()
      const xml = await (await fetch(new URL('sitemap.xml', root))).text()
      const sitemap = new DOMParser().parseFromString(xml, 'application/xml')
      const locations = [...sitemap.querySelectorAll('urlset > url > loc')].map(loc => loc.textContent)
      const api = await import(new URL('pagefind/pagefind.js', root))
      await api.options({ baseUrl: new URL(root).pathname })
      const { results } = await api.search(null)
      const records = await Promise.all(results.map(result => result.data()))
      const paths = new Map(), failures = []
      const headings = await (await fetch(new URL('search-headings.json', root))).json()
      const fallback = new Set(headings.map(item => new URL(item.id, root).href))
      if (fallback.size !== records.length) failures.push('Heading count differs from the full-text index')
      for (const record of records) {
        const target = new URL(record.url, root)
        if (!target.href.startsWith(root) || !fallback.has(target.href)) { failures.push(target.href); continue }
        const path = target.pathname.slice(new URL(root).pathname.length)
        if (!paths.has(path)) paths.set(path, [])
        paths.get(path).push(decodeURIComponent(target.hash.slice(1)))
      }
      if (!robots.includes('Sitemap: ' + origin + 'sitemap.xml')) failures.push('robots.txt')
      for (const [path, anchors] of paths) {
        if (!/^(types|algorithms|guide|reference|engine|deployment)\//.test(path)) { failures.push(path); continue }
        const response = await fetch(new URL(path, root))
        const doc = new DOMParser().parseFromString(await response.text(), 'text/html')
        const canonical = doc.querySelectorAll('link[rel=canonical]')
        if (canonical.length !== 1 || canonical[0].href !== origin + path) failures.push('Canonical for ' + path)
        const headings = [...doc.querySelectorAll('article :is(h1,h2,h3,h4,h5,h6)')].map(h => h.id)
        if (!response.ok || JSON.stringify(anchors.sort()) !== JSON.stringify(headings.sort())) failures.push(path)
      }
      return { paths: [...paths.keys()].sort(), failures, locations }
    }, url)
    const expected = [...collectionArticles, 'reference/transactions/', 'reference/functions/', 'engine/', 'deployment/', 'reference/', 'types/', 'types/flight-fares/', 'algorithms/', 'reference/directed-path-edges/', 'guide/getting-started/',
      ...['collection-models', 'queues', 'drivers', 'postgresql', 'embedded', 'nano-esp32', 'server', 'cluster', 'serverless'].map(slug => 'guide/' + slug + '/')]
    for (const [family, names] of Object.entries(families)) {
      expected.push(...names.map(name => (family === 'types' ? '' : 'algorithms/') + family + '/' + name + '/'))
    }
    assert.deepEqual(paths, expected.sort())
    const routes = ['', 'lab/', 'lab/rest/', 'lab/route-selection/', ...expected]
    assert.deepEqual(locations.sort(), routes.map(path => 'https://docs.reddb.io/' + path).sort())
    assert.deepEqual(failures, [])
  } finally { await page.close() }
})

test('WebMCP reads a published contract and runs the linked private graph', async () => {
  const agentBrowser = await chromium.launch({
    channel: process.env.REDDB_DOCS_TEST_BROWSER === 'chrome' ? 'chrome' : undefined,
    args: ['--enable-features=WebMCP,WebMCPTesting'],
  })
  try {
    const page = await agentBrowser.newPage()
    const downloads = []
    page.on('request', req => downloads.push(req.url()))
    async function names() {
      return page.evaluate(async () => (await (document.modelContext ?? navigator.modelContext).getTools()).map(t => t.name).sort())
    }
    function invoke(name, input) {
      return page.evaluate(async ([name, input]) => {
        const context = document.modelContext ?? navigator.modelContext
        const tool = (await context.getTools()).find(t => t.name === name)
        // Chromium's original navigator API takes serialized arguments.
        return JSON.parse(await context.executeTool(tool, document.modelContext ? input : JSON.stringify(input)))
      }, [name, input])
    }
    await page.goto(url)
    assert.deepEqual(await names(), ['read_reddb_section', 'search_reddb_docs'])
    assert.ok(!downloads.some(path => path.endsWith('/pagefind.js')))
    const { matches } = await invoke('search_reddb_docs', { query: 'directed_path_edges signature' })
    const signature = matches.find(hit => hit.url === url + 'reference/directed-path-edges/#signature')
    assert.ok(signature)
    const section = await invoke('read_reddb_section', { section: signature.section })
    assert.equal(section.url, signature.url)
    assert.match(section.text, /optional fifth array/i)
    assert.ok(section.lab.startsWith(url + 'lab/route-selection/?'))
    assert.deepEqual(await invoke('search_reddb_docs', { query: 'qqxxxyyzz' }), { matches: [] })
    await assert.rejects(invoke('read_reddb_section', { section: '../legacy/' }))
    await page.goto(section.lab)
    await page.locator('[data-route-lab][toolname] button:enabled').waitFor()
    assert.ok((await names()).includes('run_reddb_route_lab'))
    for (const [algorithm, destinations] of [['bfs', ['FCO']], ['dijkstra', ['MAD', 'CIA']]]) {
      const result = await invoke('run_reddb_route_lab', { algorithm, source: 'LIS', targets: 'CIA,FCO', direct: 16000 })
      assert.deepEqual(result.columns, ['step', 'edge_rid', 'from_label', 'to_label', 'weight'])
      assert.deepEqual(result.rows.map(row => row[3]), destinations)
      const log = await page.evaluate(() => JSON.parse(sessionStorage.getItem('reddb-docs-query-history-v1')))
      assert.equal(log.at(-1).sql, result.sql)
      assert.ok(result.sql.includes("'" + algorithm + "'"))
      assert.deepEqual(result.phases, log.at(-1).phases)
      await closeExplorer(page)
    }
    assert.ok(!downloads.some(path => path.includes('flight-sample')))
  } finally { await agentBrowser.close() }
})

test('fare transactions expose the staged and final table reads and each timed SQL call', async () => {
  const page = await browser.newPage()
  try {
    await page.goto(url + 'reference/')
    await page.locator('article').getByRole('link', { name: 'Transactions', exact: true }).click()
    await page.locator('article').getByRole('link', { name: 'fare transaction lab' }).click()
    const form = page.locator('[data-fare-transaction]')
    const price = form.getByRole('spinbutton')
    const stage = form.getByRole('button', { name: 'Stage price change' })
    const drawer = page.getByRole('dialog', { name: 'Data explorer' })
    const requests = () => page.evaluate(() => JSON.parse(sessionStorage.getItem('reddb-docs-query-history-v1') || '[]'))
    await stage.waitFor()
    await price.fill('-1')
    await stage.click()
    assert.deepEqual(await requests(), [])
    for (const [decision, input, pending, final, cents] of [['COMMIT', '950.01', '€950.01', '€950.01', 95001], ['ROLLBACK', '0', '€0.00', '€1,080.25', 108025]]) {
      if (decision === 'ROLLBACK') await page.setViewportSize({ width: 390, height: 844 })
      assert.equal(await form.getByRole('button', { name: decision, exact: true }).isDisabled(), true)
      await price.fill(input)
      await stage.click()
      await form.getByText('Pending price: ' + pending + '.', { exact: false }).waitFor()
      assert.equal(await stage.isDisabled(), true)
      await form.getByRole('button', { name: decision, exact: true }).click()
      await drawer.getByText('After ' + decision, { exact: true }).waitFor()
      assert.deepEqual(await cells(page), ['Before BEGIN', '€1,080.25', 'After UPDATE', pending, 'After ' + decision, final])
      const log = (await requests()).slice(-8)
      assert.deepEqual(log.map(row => row.method), ['CREATE', 'INSERT', 'SELECT', 'BEGIN', 'UPDATE', 'SELECT', decision, 'SELECT'])
      for (const row of log) {
        assert.equal(row.source, 'Fare lab (memory)')
        assert.equal(row.status, 'OK')
        assert.equal(row.requestBody, row.sql)
        assert.ok(Number.isFinite(row.durationMs) && row.durationMs >= 0)
        assert.equal(row.phases[0].durationMs, row.durationMs)
      }
      assert.equal(JSON.parse(log.at(-1).responseBody).rows[0][0], cents)
      if (decision === 'COMMIT') await closeExplorer(page)
    }
    await drawer.getByRole('button', { name: 'View query in console' }).click()
    const panel = page.locator('[data-developer-panel]')
    await panel.getByText('16 queries this session').waitFor()
    await panel.getByRole('tab', { name: 'Timing', exact: true }).click()
    await panel.getByText('Wasm query', { exact: true }).waitFor()
  } finally { await page.close() }
})

test('the explorer fills the open drawer, announces the graph once and clears a failed editor', async () => {
  const page = await browser.newPage({ viewport: { width: 360, height: 740 }, reducedMotion: 'reduce' })
  const worker = Promise.withResolvers(), graph = Promise.withResolvers(), editor = Promise.withResolvers()
  try {
    await page.route('**/GraphExplorer-*.js', async route => { await graph.promise; await route.continue() })
    await page.route('**/CodeField-*.js', async route => { await editor.promise; await route.abort() })
    await page.goto(url + 'lab/route-selection/')
    await page.context().route('**/worker-*.js', async route => { await worker.promise; await route.continue() })
    await page.getByRole('button', { name: 'Run path query' }).click()
    const drawer = page.getByRole('dialog', { name: 'Data explorer' })
    const initial = drawer.locator('[data-skeleton][aria-hidden=true]')
    await initial.waitFor()
    assert.equal(await drawer.getByRole('status').count(), 1)
    const body = drawer.locator('[data-dialog-body]')
    assert.ok((await initial.boundingBox()).height > (await body.boundingBox()).height / 2)
    assert.ok(await body.evaluate(el => el.scrollHeight <= el.clientHeight + 1))
    worker.resolve()

    const pending = drawer.getByRole('status', { name: 'Loading graph' })
    await pending.waitFor()
    assert.equal(await pending.getAttribute('data-shape'), 'graph')
    assert.equal(await pending.getAttribute('aria-busy'), 'true')
    assert.equal(await pending.evaluate(el => getComputedStyle(el).animationName), 'none')
    assert.ok(await drawer.evaluate(el => el.scrollWidth <= el.clientWidth))
    graph.resolve()
    await drawer.locator('[data-graph-explorer]').waitFor()
    assert.equal(await drawer.locator('[data-skeleton]').count(), 0)

    await drawer.getByRole('button', { name: 'Edit SQL', exact: true }).click()
    const placeholder = page.getByRole('status', { name: 'Loading SQL editor' })
    await placeholder.waitFor()
    editor.resolve()
    await page.getByRole('alert').filter({ hasText: 'Could not load the SQL editor' }).waitFor()
    assert.equal(await placeholder.count(), 0)
  } finally {
    worker.resolve()
    graph.resolve()
    editor.resolve()
    await page.close()
  }
})

test('directed path reference opens a shareable private graph experiment', async () => {
  const page = await browser.newPage()
  try {
    const downloads = []
    page.on('request', request => { if (/\.wasm(?:$|\?)|flight-sample.*\.gz/.test(request.url())) downloads.push(request.url()) })
    await page.goto(url)
    await page.getByRole('link', { name: /^Queries / }).click()
    await page.locator('article').getByRole('link', { name: 'Directed path queries' }).click()
    await page.locator('article #empty-result').waitFor()
    assert.deepEqual(downloads, [])
    await page.getByRole('link', { name: 'Run this query in the lab' }).click()
    const form = page.locator('[data-route-lab]')
    await form.locator('button:enabled').waitFor()
    assert.equal(await form.getByLabel('Algorithm').inputValue(), 'dijkstra')
    assert.deepEqual(downloads, [])
    const drawer = page.getByRole('dialog', { name: 'Data explorer' })
    const run = async () => {
      await form.getByRole('button', { name: 'Run path query' }).click()
      await drawer.locator('.result-summary, .tool-error').first().waitFor()
      assert.deepEqual(await drawer.locator('.tool-error').allTextContents(), [])
      const table = drawer.getByRole('button', { name: 'Table view' })
      if (await table.isVisible()) await table.click()
      return drawer.locator('[data-table-explorer] tbody tr').evaluateAll(rows =>
        rows.map(row => [...row.querySelectorAll('td')].slice(1).map(cell => cell.textContent.trim())))
    }
    const legs = rows => rows.map(([step, , from, to, cents]) => [step, from, to, cents])
    assert.deepEqual(legs(await run()), [['1', 'LIS', 'MAD', '4000'], ['2', 'MAD', 'CIA', '5500']])
    await closeExplorer(page)
    await form.getByLabel('Targets').selectOption('FCO')
    assert.deepEqual(legs(await run()), [['1', 'LIS', 'FCO', '16000']])
    await closeExplorer(page)
    await form.getByLabel('Targets').selectOption('CIA,FCO')
    await form.getByLabel(/fare \(cents\)/).fill('9499')
    await page.locator('.article-toc summary').click()
    await page.getByRole('navigation', { name: 'On this page' }).getByRole('link', { name: 'Find the fare that changes the path' }).click()
    assert.equal(new URL(page.url()).searchParams.get('direct'), '9499')
    await page.reload()
    await form.locator('button:enabled').waitFor()
    assert.equal(await form.getByLabel(/fare \(cents\)/).inputValue(), '9499')
    assert.deepEqual(legs(await run()), [['1', 'LIS', 'FCO', '9499']])
    await drawer.getByRole('link', { name: 'Read the weight contract' }).click()
    await page.waitForURL(url + 'reference/directed-path-edges/#weight')
    await page.goBack()
    await form.locator('button:enabled').waitFor()
    assert.equal(await form.getByLabel(/fare \(cents\)/).inputValue(), '9499')
    await form.getByLabel('Source').selectOption('FCO')
    await form.getByLabel('Targets').selectOption('LIS')
    await form.getByRole('button', { name: 'Run path query' }).click()
    await drawer.getByText(/0 rows/, { exact: false }).first().waitFor()
    await drawer.getByRole('button', { name: 'View query in console' }).click()
    const log = await page.evaluate(() => JSON.parse(sessionStorage.getItem('reddb-docs-query-history-v1')))
    assert.equal(log.at(-1).source, 'Route lab (memory)')
    assert.deepEqual(log.at(-1).phases.map(p => p.label), ['Prepare private graph', 'Wasm query'])
    assert.ok(log.at(-1).sql.includes('directed_path_edges('))
    assert.ok(!downloads.some(path => path.includes('flight-sample')))
    assert.deepEqual(await page.evaluate(async root => (await import(new URL('browser/docs-engine.js', root))).files(), url), [])
  } finally { await page.close() }
})

test('navbar search opens the matching heading from the landing, reader and mobile', async () => {
  const page = await browser.newPage()
  try {
    const requests = []
    page.on('request', req => requests.push(new URL(req.url()).pathname))
    await page.goto(url)
    const search = page.getByRole('button', { name: 'Search docs', exact: true })
    await search.waitFor()
    await page.keyboard.press('Control+k')
    const palette = page.getByRole('dialog', { name: 'Search documentation' })
    const input = palette.getByRole('combobox')
    const results = palette.getByRole('option')
    await results.filter({ hasText: 'Open SQL editor' }).waitFor()
    assert.ok(!requests.some(path => path.includes('/pagefind/')))
    assert.ok(await input.evaluate(el => el === document.activeElement))
    await input.fill('BFS Traversal')
    await results.filter({ hasText: 'BFS Traversal · Pathfinding Algorithms' }).first().waitFor()
    assert.match(await results.first().innerText(), /BFS Traversal · Pathfinding Algorithms/)
    assert.ok(!requests.some(path => path.endsWith('.wasm') && !path.includes('/search/')))
    await page.keyboard.press('ArrowDown')
    await page.keyboard.press('ArrowUp')
    await page.keyboard.press('Enter')
    await page.waitForURL(url + 'algorithms/graph/pathfinding/#bfs-traversal')
    assert.equal(await page.locator(':target').textContent(), 'BFS Traversal')

    await page.setViewportSize({ width: 320, height: 720 })
    await search.waitFor()
    await page.locator('#docs-search kbd').first().waitFor({ state: 'hidden' })
    const button = await search.boundingBox(), icon = await search.locator('svg').boundingBox()
    assert.ok(Math.abs((button.x + button.width / 2) - (icon.x + icon.width / 2)) <= 1)
    async function find(term, title, destination) {
      await search.click()
      await input.fill(term)
      await results.filter({ hasText: title }).first().click()
      await page.waitForURL(url + destination)
      await palette.waitFor({ state: 'hidden' })
    }
    await find('GeoPoint', 'GeoPoint · Geo Types', 'types/geo/#geopoint')
    assert.equal(await page.locator(':target').textContent(), 'GeoPoint')
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true)
    await page.getByRole('button', { name: 'Contents', exact: true }).click()
    await find('Longitude', 'Longitude · Geo Types', 'types/geo/#longitude')
    assert.equal(await page.locator('main').evaluate(main => main.inert), false)
    await find('pgx', 'Go with pgx · PostgreSQL connections', 'guide/postgresql/#pgx')
    await find('Weight and path selection', 'Weight and path selection · directed_path_edges', 'reference/directed-path-edges/#weight')
    await find('directed_path_edges zero rows', 'Does an empty result guarantee there is no path?', 'reference/directed-path-edges/#empty-result')
    await find('how to install RedDB?', 'Install the CLI', 'guide/getting-started/#install')
    await search.click()
    await input.fill('qqxxxyyzz')
    await palette.getByText(/No matching sections/).waitFor()
    await page.keyboard.press('Escape')
    await palette.waitFor({ state: 'hidden' })
    await page.keyboard.press('/')
    await input.fill('playground')
    const current = page.url()
    await results.filter({ hasText: 'Open SQL editor' }).first().click()
    await page.getByLabel('SQL editor').waitFor()
    assert.equal(page.url(), current)
  } finally { await page.close() }
})

test('hybrid search loads on open, reuses the model and resolves indirect questions', async t => {
  const context = await browser.newContext()
  const page = await context.newPage()
  try {
    const assets = []
    context.on('request', req => assets.push(req.url()))
    await page.goto(url)
    const button = page.getByRole('button', { name: 'Search docs', exact: true })
    await button.waitFor()
    if (!(await page.locator('#docs-search').evaluate(n => n.hasAttribute('data-hybrid')))) return t.skip('Hybrid search disabled')
    assert.ok(!assets.some(path => path.includes('/search/') || path.endsWith('search-worker.js')))
    await button.click()
    const palette = page.getByRole('dialog', { name: 'Search documentation' })
    const input = palette.getByRole('combobox')
    await page.evaluate(async () => {
      const cache = await caches.open('reddb-docs-search-v1')
      const deadline = performance.now() + 15000
      while ((await cache.keys()).length < 3 && performance.now() < deadline) {
        await new Promise(resolve => requestAnimationFrame(resolve))
      }
    })
    const manifest = await page.evaluate(async root => (await fetch(root + 'search/manifest.json')).json(), url)
    const binary = key => url + 'search/' + manifest[key] + '.bin'
    const cacheKeys = () => page.evaluate(async () => (await (await caches.open('reddb-docs-search-v1')).keys()).map(req => req.url))
    const first = await cacheKeys()
    const wasm = url + 'search/' + manifest.engine + '.wasm'
    assert.deepEqual(first.sort(), [binary('model'), binary('index'), wasm].sort())
    assert.ok(!assets.some(path => path.includes('reddb_ffi')))
    await input.fill('Which machine owns a write in a distributed installation?')
    await palette.getByRole('option').filter({ hasText: 'How a write finds its owner' }).first().waitFor()
    assert.ok(!assets.some(path => path.includes('/pagefind/')))
    // Simulate a docs-only update. The other two entries must be reusable.
    await page.evaluate(async path => (await caches.open('reddb-docs-search-v1')).delete(path), binary('index'))
    const requests = []
    await context.route('**/search/*', route => {
      const path = route.request().url()
      requests.push(path)
      return path === wasm || path === binary('model') ? route.abort() : route.continue()
    })
    await page.goto(url + 'guide/queues/')
    assets.length = 0
    await button.click()
    await input.fill('QUEUE GROUP SEEK')
    await palette.getByRole('option').filter({ hasText: 'Replay one fanout group' }).first().waitFor()
    assert.ok(requests.includes(binary('index')), requests.join(', '))
    assert.ok(!requests.includes(binary('model')) && !requests.includes(wasm))
    assert.deepEqual((await cacheKeys()).sort(), first.sort())
    assert.ok(!assets.some(path => path.includes('/pagefind/')))
  } finally { await context.close() }
})

test('keyword search works without the embedding model', async t => {
  const context = await browser.newContext()
  const page = await context.newPage()
  try {
    await page.goto(url)
    if (!(await page.locator('#docs-search').evaluate(n => n.hasAttribute('data-hybrid')))) return t.skip('Hybrid search disabled')
    const model = await page.evaluate(async root => (await fetch(root + 'search/manifest.json')).json(), url)
    let blocked = false
    await context.route(url + 'search/' + model.model + '.bin', route => { blocked = true; return route.abort() })
    await context.route('**/pagefind/**', route => route.abort())
    await page.getByRole('button', { name: 'Search docs', exact: true }).click()
    const palette = page.getByRole('dialog', { name: 'Search documentation' })
    await palette.getByRole('combobox').fill('replay queue group')
    await palette.getByRole('option').filter({ hasText: 'Replay one fanout group' }).first().waitFor()
    assert.ok(blocked)
  } finally { await context.close() }
})

test('Pagefind takes over if the search worker fails', async () => {
  const context = await browser.newContext()
  const page = await context.newPage()
  try {
    await context.route('**/search-worker.js', route => route.abort())
    await page.goto(url + 'types/')
    const fallback = page.waitForRequest('**/pagefind/pagefind.js')
    await page.getByRole('button', { name: 'Search docs', exact: true }).click()
    const palette = page.getByRole('dialog', { name: 'Search documentation' })
    await palette.getByRole('combobox').fill('GeoPoint')
    await fallback
    await palette.getByRole('option').filter({ hasText: 'GeoPoint · Geo Types' }).first().waitFor()
  } finally { await context.close() }
})

test('search can still open a section when the full-text index fails', async () => {
  const page = await browser.newPage()
  try {
    await page.route('**/pagefind/**', route => route.abort())
    await page.goto(url + 'guide/drivers/')
    await page.getByRole('button', { name: 'Search docs', exact: true }).click()
    const palette = page.getByRole('dialog', { name: 'Search documentation' })
    const input = palette.getByRole('combobox')
    await input.fill('GeoPiont')
    await palette.getByRole('option').filter({ hasText: 'GeoPoint · Geo Types' }).first().click()
    await page.waitForURL(url + 'types/geo/#geopoint')
    assert.equal(await page.locator(':target').textContent(), 'GeoPoint')
  } finally { await page.close() }
})

test('Nano installer keeps USB disabled without a release or Web Serial', async () => {
  const page = await browser.newPage({ viewport: { width: 390, height: 844 } })
  try {
    await page.addInitScript(() => Object.defineProperty(navigator, 'serial', { value: undefined }))
    let images = []
    await page.route('**/nano-esp32/firmware.json', route => route.fulfill({ json: images }))
    await page.goto(url + 'guide/nano-esp32/')
    await page.getByText(/No verified Nano/).waitFor()
    assert.ok(await page.locator('#nano-install').isDisabled())
    await page.getByRole('button', { name: 'Quick preferences' }).click()
    await page.getByRole('dialog', { name: 'Quick preferences' }).getByText('Dark', { exact: true }).click()
    await page.keyboard.press('Escape')
    const colors = selector => page.locator(selector).evaluate(el => {
      const style = getComputedStyle(el)
      return [style.color, style.backgroundColor]
    })
    assert.deepEqual(await colors('#nano-version'), await colors('body'))
    images = [{ version: '1.2.3', sha256: 'a'.repeat(64), md5: 'b'.repeat(32) }]
    await page.reload()
    await page.getByText(/Use Chrome or Edge/).waitFor()
    assert.ok(await page.locator('#nano-erase').isDisabled())
    assert.equal(await page.locator('#nano-version option').innerText(), 'Latest available')
    assert.doesNotMatch(await page.locator('#nano').innerText(), /1\.2\.3/)
    assert.equal(await page.locator('#nano-release').getAttribute('href'), 'https://github.com/reddb-io/reddb/releases/tag/v1.2.3')
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth))
  } finally { await page.close() }
})

test('Nano installer verifies firmware, target and readback before reporting success', async () => {
  const page = await browser.newPage()
  const bin = Buffer.alloc(16 * 1024 * 1024, 0xff)
  bin[0x10100] = 0x42
  const sha256 = createHash('sha256').update(bin).digest('hex')
  const md5 = createHash('md5').update(bin).digest('hex')
  try {
    await page.route('**/nano-esp32/firmware.json', route => route.fulfill({ json: [
      { version: '1.2.4', sha256: '0'.repeat(64), md5 }, { version: '1.2.3', sha256, md5 },
    ] }))
    await page.addInitScript(() => {
      window.events = []
      // Keep the repeated 16 MiB downloads out of the Playwright control connection.
      const fetch = window.fetch
      window.fetch = (path, options) => {
        if (!/^\.\/1\.2\.[34]\.bin$/.test(path)) return fetch(path, options)
        const bin = new Uint8Array(16 * 1024 * 1024).fill(0xff)
        bin[0x10100] = 0x42
        return Promise.resolve(new Response(bin))
      }
      Object.defineProperty(navigator, 'serial', { value: {
        async requestPort() {
          if (window.scenario === 'cancel') throw new DOMException('Cancelled', 'NotFoundError')
          return { getInfo: () => ({}), close: async () => window.events.push('close') }
        },
      } })
    })
    await page.goto(url + 'guide/nano-esp32/')
    await page.locator('#nano-erase:enabled').waitFor()
    // Exercise the distributed esptool bundle, including compression and progress.
    // Replace only the operations that need the physical board.
    await page.evaluate(async md5 => {
      const { ESPLoader } = await import('./esptool.js')
      Object.assign(ESPLoader.prototype, {
        async main() {
          this.IS_STUB = true
          this.FLASH_WRITE_SIZE = 16384
          this.chip = { CHIP_NAME: window.scenario === 'chip' ? 'ESP32' : 'ESP32-S3', BOOTLOADER_FLASH_OFFSET: 0 }
        },
        async detectFlashSize() { return window.scenario === 'size' ? '4MB' : '16MB' },
        async getSecurityInfo() { return { parsedFlags: {}, flashCryptCnt: window.scenario === 'protected' ? 1 : 0 } },
        async eraseFlash() { window.events.push('erase') },
        async flashDeflBegin(size, compressed, offset) {
          window.events.push(['write', offset, size])
          return Math.ceil(compressed / this.FLASH_WRITE_SIZE)
        },
        async flashDeflBlock() {},
        async flashDeflFinish() {},
        async flashMd5sum(offset, size) {
          window.events.push(['verify', offset, size])
          return window.scenario === 'readback' ? 'bad' : md5
        },
        async after() { window.events.push('reset') },
      })
    }, md5)
    const consent = page.locator('#nano-erase')
    const install = page.locator('#nano-install')
    async function run(scenario, expected) {
      await page.evaluate(value => { window.scenario = value; window.events = [] }, scenario)
      assert.ok(await install.isDisabled())
      await consent.check()
      await install.click()
      await page.locator('#nano-erase:enabled:not(:checked)').waitFor()
      assert.match(await page.locator('#nano-status').innerText(), expected)
      return page.evaluate(() => window.events)
    }
    assert.deepEqual(await run('cancel', /No port selected/), [])
    assert.deepEqual(await run('hash', /SHA-256/), [])
    await consent.check()
    await page.locator('#nano-version').selectOption('1.2.3')
    for (const failure of ['chip', 'size', 'protected']) {
      assert.deepEqual(await run(failure, /Nothing was written/), ['close'])
    }
    const operations = ['erase', ['write', 0, 0x11000], ['verify', 0, bin.length]]
    assert.deepEqual(await run('readback', /verification failed/), [...operations, 'close'])
    assert.deepEqual(await run('ok', /RedDB Nano installed and verified/), [...operations, 'reset', 'close'])
    assert.equal(await page.locator('#nano progress').getAttribute('value'), '100')
  } finally { await page.close() }
})

test('guides and the console describe current behavior without RedDB release numbers', async () => {
  const { version } = JSON.parse(await readFile(new URL('../../browser/package.json', import.meta.url), 'utf8'))
  const page = await browser.newPage()
  try {
    for (const path of [...collectionArticles, '', 'guide/getting-started/', 'guide/drivers/', 'guide/queues/', 'guide/collection-models/',
      'guide/server/', 'guide/cluster/', 'guide/serverless/', 'deployment/', 'types/', 'types/overview/', 'reference/functions/', 'reference/directed-path-edges/']) {
      await page.goto(url + path)
      // Allow loopback addresses such as 127.0.0.1 in commands.
      assert.doesNotMatch(await page.locator('body').innerText(), /(?<![\w.])v?\d+\.\d+\.\d+\b(?!\.\d)/, path)
    }
    await page.getByRole('button', { name: /Developer Console/ }).click()
    await page.getByRole('tab', { name: 'Local database' }).click()
    const engine = page.locator('.db-stats div').filter({ hasText: 'RedDB Browser' })
    assert.equal(await engine.locator('dd').innerText(), 'RedDB Browser')
    const serverVersion = process.env.REDDB_SERVER_VERSION || version
    await page.goto(url + 'guide/server/')
    assert.ok((await page.locator('body').innerText()).includes('ghcr.io/reddb-io/reddb:latest'))
    assert.ok(await page.locator(`a[href*="/blob/v${serverVersion}/"]`).count())
  } finally { await page.close() }
})

test('editorial hints, citations and warnings are readable before JavaScript loads', async () => {
  const page = await browser.newPage({ javaScriptEnabled: false, viewport: { width: 390, height: 844 } })
  try {
    await page.goto(url + 'types/network/')
    const port = page.locator('article [data-callout=info] p > mark[data-highlight=mark]')
    assert.equal(await port.innerText(), '443')
    assert.equal(await port.evaluate(el => getComputedStyle(el.parentElement).display), 'block')
    await page.goto(url + 'types/validation/')
    assert.equal(await page.locator('article [data-callout=success]').count(), 1)
    assert.doesNotMatch(await page.locator('article').innerText(), /\[!TIP\]/)
    await page.goto(url + 'guide/getting-started/')
    const quote = page.locator('article [data-blockquote]')
    assert.match(await quote.locator('blockquote[cite]').innerText(), /One query language/)
    assert.equal(await quote.locator('figcaption').innerText(), 'RedDB README')
    await page.goto(url + 'reference/transactions/')
    assert.equal(await page.locator('[data-prose] strong[data-highlight=underline]').innerText(), 'same connection')
    await page.goto(url + 'lab/rest/')
    assert.match(await page.locator('[data-prose] strong[data-highlight=strong]').innerText(), /removes the selected row/)
    await page.goto(url + 'deployment/')
    assert.match(await page.locator('article [data-callout=warning]').innerText(), /Mount the data directory/)
    await page.goto(url + 'guide/nano-esp32/')
    assert.match(await page.locator('[data-callout=danger] strong[data-highlight=strong]').innerText(), /all saved data/)
    await page.goto(url + 'algorithms/vectors/ivf/')
    assert.match(await page.locator('article [data-callout=neutral]').first().innerText(), /What runs in the browser/)
  } finally { await page.close() }
})

test('collection articles keep advice in the main column before code without JavaScript', async () => {
  const page = await browser.newPage({ javaScriptEnabled: false, viewport: { width: 375, height: 780 } })
  try {
    for (const path of [collectionRoot, ...collectionArticles, 'guide/queues/']) {
      await page.goto(url + path)
      const article = page.locator('article')
      assert.equal(await article.locator('h1').count(), 1, path)
      assert.ok(await article.locator('h2').count() >= 2, path)
      assert.equal(await article.locator('.reader-examples [data-callout]').count(), 0, path)
      if (!path.endsWith('/airports/')) {
        assert.ok(await article.locator('.reader-prose [data-callout]').count(), path)
      }
      for (const pair of await article.locator('.reader-pair:has(.reader-examples)').all()) {
        const text = await pair.locator('.reader-prose').boundingBox()
        assert.ok((await pair.locator('.reader-examples').boundingBox()).y >= text.y + text.height - 1, path)
      }
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), path)
    }
  } finally { await page.close() }
})

test('old collection bookmarks open the matching articles and preserve the query string', async () => {
  const page = await browser.newPage()
  try {
    for (const [id, target] of [
      ['graph', 'graphs/'], ['chunks', 'api-metrics/#chunks'], ['catalog', 'catalog/'],
      ['browser-examples', 'airports/'], ['airport-graph', 'airports/#airport-graph'],
    ]) {
      await page.goto(url + collectionRoot + '?from=docs#' + id, { waitUntil: 'commit' })
      const destination = new URL(target, url + collectionRoot)
      destination.search = '?from=docs'
      await page.waitForURL(destination.href)
      if (destination.hash) await page.locator('article h2:target').waitFor()
    }
  } finally { await page.close() }
})

test('collection tour and type index lead to the corresponding examples', async () => {
  const page = await browser.newPage({ viewport: { width: 390, height: 844 } })
  try {
    await page.goto(url + 'guide/collection-models/')
    const tour = page.locator('.reader-prose').getByRole('region', { name: 'Choose a collection model' })
    const next = tour.getByRole('button', { name: 'Next slide' })
    await tour.getByRole('link', { name: 'Explore Table', exact: true }).waitFor()
    const seen = new Set()
    const glyphs = new Set()
    for (let i = 0; i < 8; i++) {
      assert.ok(await tour.locator('[data-code-block] code').isVisible())
      const link = tour.getByRole('link')
      seen.add(await link.evaluate(a => a.href))
      glyphs.add(await tour.locator('[role=group] svg').first().innerHTML())
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth))
      await next.press('Enter')
    }
    assert.equal(seen.size, 8)
    const models = page.locator('#sidebar').getByRole('list', { name: 'Choose a model', includeHidden: true })
    assert.deepEqual(seen, new Set(await models.locator('a').evaluateAll(links => links.map(a => a.href))))
    assert.equal(glyphs.size, 8)
    await tour.getByRole('button', { name: 'Previous slide' }).click()
    await tour.getByRole('link', { name: 'Explore Queue' }).click()
    await page.waitForURL(url + 'guide/queues/')
    await page.goto(url + 'types/')
    const index = page.locator('.type-index')
    assert.equal(await index.locator('h3').count(), 4)
    const links = await index.locator('a').evaluateAll(anchors => anchors.map(a => a.href))
    const typeLinks = links.filter(href => new URL(href).hash)
    assert.equal(new Set(typeLinks).size, 54)
    for (const slug of families.types) {
      const path = url + 'types/' + slug + '/'
      assert.ok(links.includes(path), path)
      await page.goto(path)
      await page.locator('#in-practice').waitFor()
      for (const link of links.filter(href => href.startsWith(path + '#'))) {
        const heading = page.locator(new URL(link).hash)
        const pair = page.locator('.reader-pair').filter({ has: heading })
        assert.equal(await pair.count(), 1, link)
        assert.ok(await pair.locator('mark[data-highlight]').count(), link)
        assert.ok(await pair.locator('[data-code-block][data-language=sql] code').count(), link)
      }
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), path)
    }
  } finally { await page.close() }
})

test('individual type examples return the highlighted results without the airport sample', async () => {
  const page = await browser.newPage()
  const downloads = []
  page.on('request', request => {
    if (/flight-sample|flight-directory-/.test(request.url())) downloads.push(request.url())
  })
  try {
    const examples = new Set()
    for (const slug of families.types) {
      await page.goto(url + 'types/' + slug + '/')
      for (const pair of await page.locator('.reader-pair:has([data-example^="type-"])').all()) {
        const type = await pair.locator('h2').innerText()
        const expected = await pair.locator('mark[data-highlight]').innerText()
        await pair.locator('[data-run]').click()
        await finished(page)
        const values = await cells(page)
        assert.ok(values.some(value => value.includes(expected)), type + ' expected ' + expected + ' in ' + JSON.stringify(values))
        await page.keyboard.press('Escape')
        examples.add(type)
      }
    }
    assert.equal(examples.size, 50)
    assert.deepEqual(downloads, [])
  } finally { await page.close() }
})

test('multi-statement type examples work in an empty scratch database', async () => {
  const page = await browser.newPage({ javaScriptEnabled: false })
  try {
    await createDatabaseImage(fileURLToPath(new URL('../', import.meta.url)), async () => {}, async db => {
      async function run(id) {
        const pair = page.locator('.reader-pair').filter({ has: page.locator('#' + id) })
        const sql = await pair.locator('[data-code-block][data-language=sql] code').innerText()
        const rows = []
        for (const statement of sql.split(';').map(part => part.trim()).filter(Boolean)) {
          const result = await db.query(statement)
          if (/^(SELECT|VECTOR SEARCH)/.test(statement)) rows.push(...result.rows)
        }
        return rows
      }
      await page.goto(url + 'types/primitives/')
      assert.deepEqual(await run('enum'), [['enum(1)']])
      assert.deepEqual(await run('a-vector-in-a-table'), [['Gate map']])
      assert.ok((await run('vector'))[0].includes('Gate map'))
      await page.goto(url + 'types/secrets/')
      await run('password')
      assert.deepEqual(await run('verifypassword'), [[true], [false]])
      assert.deepEqual(await run('worked-example'), [['departures']])
      await assert.rejects(run('secret'), /vault/)
    })
  } finally { await page.close() }
})

test('function examples run without a database and need no download', async () => {
  const page = await browser.newPage({ viewport: { width: 390, height: 844 } })
  const downloads = []
  page.on('request', request => {
    if (/flight-sample|flight-directory-/.test(request.url())) downloads.push(request.url())
  })
  try {
    await page.goto(url + 'reference/functions/')
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth))
    const pairs = await page.locator('.reader-pair:has([data-example^="fn-"])').all()
    assert.equal(pairs.length, functionGroups.filter(group => group.run).length)
    for (const pair of pairs) {
      const expected = await pair.locator('mark[data-highlight]').innerText()
      await pair.locator('[data-run]').click()
      await finished(page, { createSample: false })
      assert.deepEqual(await cells(page), [expected])
      await closeExplorer(page)
    }
    assert.deepEqual(downloads, [])
  } finally { await page.close() }
})

test('every documented function call returns its documented result', async () => {
  // The engine wraps numbers that JSON can't hold exactly, as in {"$decimal":"1.5"}.
  const show = value => value == null ? 'NULL' : typeof value !== 'object' ? String(value)
    : value.$uint ?? value.$decimal ?? JSON.stringify(value)
  const failures = []
  await createDatabaseImage(fileURLToPath(new URL('../', import.meta.url)), async () => {}, async db => {
    for (const statement of demoFlights.split(';').filter(part => part.trim())) await db.query(statement)
    await db.query('CREATE TABLE demo_logins (pw PASSWORD)')
    await db.query('CREATE TABLE demo_points (position GEOPOINT)')
    for (const { table, window, run, sql, intro, functions } of functionGroups) {
      const example = run?.[1] ?? sql.split(';').filter(part => part.trim()).at(-1)
      const [, mark] = /<mark>(.*?)<\/mark>/.exec(intro)
      const { rows } = await db.query(example)
      if (!rows.flat().map(show).includes(mark)) failures.push(example + ' → ' + JSON.stringify(rows, (_, v) => show(v)))
      for (const [call, , expected, , options] of functions) {
        const query = window ? `SELECT ${call} AS v, id FROM demo_flights ORDER BY id`
          : table ? `SELECT ${call} AS v FROM ${options?.from ?? 'demo_flights'}`
          : call.startsWith('GEO_WITHIN') ? `SELECT position FROM demo_points WHERE ${call}`
          : call.startsWith('VERIFY_PASSWORD') ? `SELECT ${call} AS v FROM demo_logins`
          : `SELECT ${call} AS v`
        try {
          const { columns, rows } = await db.query(query)
          const column = Math.max(columns.indexOf('v'), 0)
          const actual = rows.map(row => show(row[column])).join(', ')
          if (expected !== undefined && actual !== expected) failures.push(`${call} → ${actual}, documented as ${expected}`)
        } catch (error) { failures.push(call + ' → ' + error.message) }
      }
    }
  })
  assert.deepEqual(failures, [])
})

test('published reference pages execute their own examples, including stored and scalar SQL', async () => {
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } })
  const paths = ['', 'lab/', 'guide/getting-started/', 'guide/collection-models/airports/', 'types/', 'types/flight-fares/', 'algorithms/']
  for (const [family, slugs] of Object.entries(families)) {
    for (const slug of slugs) paths.push((family === 'types' ? '' : 'algorithms/') + family + '/' + slug + '/')
  }
  const failures = []
  page.on('pageerror', e => failures.push(e.message))
  for (const path of paths) {
    await page.goto(url + path)
    assert.equal(await page.locator('body').getAttribute('data-density'), 'comfortable')
    assert.equal(await page.locator('.rail').count(), path ? 1 : 0, path)
    assert.equal(await page.locator('#sidebar').count(), path ? 1 : 0, path)
    assert.equal(await page.locator('[data-explore]').count(), path ? 1 : 0, path)
    assert.equal(await page.locator('#docs-tools').count(), path ? 1 : 0, path)
    for (const button of await page.locator('[data-example]:not([data-example^="type-"]) [data-run]').all()) {
      await button.click()
      await finished(page)
      const values = await cells(page)
      assert.ok(values.length, path)
      if (path === 'lab/') {
        assert.equal(values.length, 1)
        assert.ok(Math.abs(Number(values[0]) - 1839.55) < 0.01, values[0])
      }
      if (path === 'types/overview/') assert.deepEqual(values, ['0012', '12'])
      if (path === 'types/validation/') assert.deepEqual(values, ['BR', 'BRL'])
      if (path === 'types/temporal/') assert.deepEqual(values, ['1705312200125', '1705312200890'])
      if (path === 'types/network/') assert.deepEqual(values, ['192.0.2.15', '443'])
      if (path === 'types/references/') assert.deepEqual(values, ['42', '43'])
      if (path === 'types/temperature/') assert.deepEqual(values, ['68'])
      if (path === 'types/locale/') assert.deepEqual(values, [
        'GIG', 'BR', 'BRA', 'BRL', 'GRU', 'BR', 'BRA', 'BRL',
        'LHR', 'GB', 'GBR', 'GBP', 'MCO', 'US', 'USA', 'USD',
      ])
      if (path.endsWith('/pathfinding/')) assert.deepEqual(values, ['LIS → FCO', '1'])
      if (path.endsWith('/cycles/')) assert.deepEqual(values, ['true'])
      if (path.endsWith('/properties/')) assert.deepEqual(values, ['36107', '72220'])
      if (path.endsWith('/hnsw/')) { assert.deepEqual(values.slice(0, 3), ['LIS', '0', 'LPMT']); assert.ok(Number(values[3]) > 0) }
      await page.keyboard.press('Escape')
    }
  }
  assert.deepEqual(failures, [])
  await page.close()
})

test('Lisbon examples read the local table row, editable JSON guide and graph edges', async () => {
  const page = await browser.newPage({ viewport: { width: 390, height: 800 } })
  const run = id => page.locator('[data-example=' + id + '] [data-run]').click()
  const drawer = page.getByRole('dialog', { name: 'Data explorer' })
  try {
    await page.goto(url + 'types/#airport-tables', { waitUntil: 'commit' })
    await page.waitForURL(url + 'guide/collection-models/airports/#airport-tables')
    await run('airport')
    await finished(page)
    assert.deepEqual(await cells(page), ['LIS', 'Lisbon', 'Lisbon Humberto Delgado Airport'])
    await closeExplorer(page)
    await run('guide')
    const guide = drawer.getByRole('region', { name: 'Document visualization' }).locator('code')
    const json = JSON.parse(await guide.innerText())
    assert.equal(json.airport_code, 'LIS')
    assert.deepEqual(json.arrival, { languages: ['pt', 'en'], meeting_point: 'Blue desk' })
    await closeExplorer(page)
    await run('bfs')
    await finished(page)
    assert.deepEqual(await cells(page), ['LIS → FCO', '1'])
    await closeExplorer(page)

    await page.evaluate(async root => {
      const engine = await import(new URL('browser/docs-engine.js', root))
      await engine.query(`UPDATE airport_guides SET guide = JSON_PARSE('{"airport_code":"LIS","arrival":{"meeting_point":"Gate 7"}}') WHERE airport_code = 'LIS'`)
    }, url)
    await page.reload()
    await run('meeting')
    await finished(page)
    assert.deepEqual(await cells(page), ['LIS', 'Gate 7'])
  } finally { await page.close() }
})

test('four airport records, arrival guides and three route presets use the local flight sample', async () => {
  const page = await browser.newPage({ viewport: { width: 390, height: 800 } })
  const drawer = page.getByRole('dialog', { name: 'Data explorer' })
  const run = id => page.locator('[data-example=' + id + '] [data-run]').click()
  try {
    await page.goto(url + 'guide/collection-models/airports/#orlando-sao-paulo-rio-london')
    await run('tripAirports')
    await finished(page)
    assert.deepEqual((await cells(page)).filter((_, i) => i % 3 === 0), ['GIG', 'GRU', 'LHR', 'MCO'])
    await closeExplorer(page)
    await run('tripGuides')
    await finished(page)
    assert.deepEqual((await cells(page)).filter((_, i) => i % 3 === 1), ['Mosaic wall', 'Yellow desk', 'Clock tower', 'Orange fountain'])
    await closeExplorer(page)
    await run('rioGuide')
    const guide = drawer.getByRole('region', { name: 'Document visualization' }).locator('code')
    assert.equal(JSON.parse(await guide.innerText()).airport_code, 'GIG')
    await closeExplorer(page)

    await page.getByRole('link', { name: 'Plan the three trips between these cities.' }).click()
    for (const [name, route] of [
      ['Orlando → São Paulo', 'MCO → JFK → GRU · 1 connection · €492.00'],
      ['São Paulo → Rio', 'GRU → GIG · 0 connections · €114.00'],
      ['Rio → London', 'GIG → GRU → MAD → LHR · 2 connections · €1,128.00'],
    ]) {
      await page.getByRole('button', { name: new RegExp(name) }).click()
      await drawer.locator('[data-graph-explorer]').waitFor()
      assert.ok((await drawer.locator('.result-summary').innerText()).includes(route), name)
      if (name === 'Rio → London') {
        await drawer.getByLabel('Route criterion').selectOption('flight-fare')
        await drawer.getByText('GIG → GRU → JFK → MAD → LHR · 3 connections · €1,058.00', { exact: false }).waitFor()
      }
      await closeExplorer(page)
    }
  } finally { await page.close() }
})

test('itinerary details follow the exact parallel edges returned by Wasm', () => {
  const large = { $uint: '9007199254740993' }
  const legs = flightLegs({ columns: ['step', 'edge_rid', 'from_label', 'to_label', 'weight'],
    rows: [[1, large, 'A', "O'Hare", 900], [2, 20, "O'Hare", 'B', 0]] })
  assert.match(flightQuery('flight-fare', ['A', 'AX'], ["O'Hare"]), /'dijkstra', '\["A","AX"\]', '\["O''Hare"\]'/)
  assert.match(flightDetailsQuery(legs), /rid IN \(9007199254740993, 20\)/)
  const details = { columns: ['rid', 'origin', 'destination', 'minutes', 'weight'], rows: [
    [19, 'A', "O'Hare", 10, 1200], [20, "O'Hare", 'B', 8, 0], [large, 'A', "O'Hare", 30, 900],
  ] }
  const result = flightResult(legs, details, 'Origin', 'Destination')
  assert.deepEqual(result.pathEdges, [2, 1])
  assert.deepEqual(result.rows, [['A', "O'Hare", 30, '€9.00'], ["O'Hare", 'B', 8, '€0.00']])
})

test('Algorithms opens the current rail online with a previous reader in its offline cache', { timeout: 180000 }, async () => {
  const page = await browser.newPage()
  try {
    const scope = new URL('algorithms/', url).href
    await page.goto(scope)
    await page.evaluate(() => navigator.serviceWorker.register('./fare-api-worker.js').then(() => undefined))
    await page.waitForFunction(() => navigator.serviceWorker.controller?.scriptURL.endsWith('/algorithms/fare-api-worker.js'), undefined, { timeout: 120000 })
    await page.evaluate(async scope => {
      const name = (await caches.keys()).find(key => key.startsWith('reddb-fare-lab:' + scope + ':'))
      const cache = await caches.open(name)
      await cache.put(scope + 'index.html', new Response('<nav class="rail"><a>Old algorithms rail</a></nav>', { headers: { 'Content-Type': 'text/html' } }))
      await cache.put(new URL('../workspace.js', scope), new Response('window.staleWorkspace = true', { headers: { 'Content-Type': 'text/javascript' } }))
    }, scope)
    await page.goto(new URL('engine/', url).href)
    const labels = () => page.locator('.rail a').evaluateAll(links => links.map(link => link.textContent.trim()))
    const expected = await labels()
    assert.ok(expected.includes('Engine') && expected.includes('Introduction'))
    await page.locator('#sidebar').getByRole('link', { name: 'Algorithms', exact: true }).click()
    await page.waitForURL(scope)
    assert.deepEqual(await labels(), expected)
    assert.equal(await page.evaluate(() => window.staleWorkspace), undefined)
  } finally { await page.close() }
})

test('Lisbon to Rome reopens offline and routes from the saved local graph', { timeout: 300000 }, async () => {
  const profile = await mkdtemp(join(tmpdir(), 'reddb-itinerary-'))
  const engine = browser.browserType()
  const lab = url + 'algorithms/#lisbon-to-rome'
  let context
  try {
    context = await engine.launchPersistentContext(profile)
    const first = await context.newPage()
    await first.goto(lab)
    await first.locator('[data-example=itinerary] [data-run]').click()
    await finished(first)
    assert.deepEqual(await cells(first), ['LIS', 'FCO', '180', '€160.00'])
    await first.waitForFunction(() => navigator.serviceWorker.controller?.scriptURL.endsWith('/algorithms/fare-api-worker.js'), undefined, { timeout: 120000 })
    await context.close()
    context = undefined

    context = await engine.launchPersistentContext(profile, { offline: true })
    const page = await context.newPage()
    const response = await page.goto(lab)
    assert.equal(response.fromServiceWorker(), true)
    assert.equal(await page.evaluate(() => navigator.onLine), false)
    await page.locator('[data-example=itinerary] [data-run]').click()
    const drawer = page.getByRole('dialog', { name: 'Data explorer' })
    await drawer.getByText(/0 connections · €160.00/).waitFor({ timeout: 120000 })
    await finished(page)
    assert.deepEqual(await cells(page), ['LIS', 'FCO', '180', '€160.00'])
    await drawer.getByLabel('Route criterion').selectOption('flight-fare')
    await drawer.getByText(/LIS → MAD → CIA · 1 connection · €95.00/).waitFor({ timeout: 120000 })
    assert.deepEqual(await cells(page), ['LIS', 'MAD', '75', '€40.00', 'MAD', 'CIA', '145', '€55.00'])
  } finally {
    await context?.close()
    await rm(profile, { recursive: true, force: true })
  }
})

test('Lisbon to Rome reads local flights, compares city itineraries and records query and routing timings', async () => {
  const page = await browser.newPage({ viewport: { width: 390, height: 800 } })
  try {
    await page.goto(url + 'algorithms/#lisbon-to-rome')
    const run = page.locator('[data-example=itinerary] [data-run]')
    const drawer = page.getByRole('dialog', { name: 'Data explorer' })
    const from = drawer.getByLabel('Departure city'), to = drawer.getByLabel('Arrival city')
    const criterion = drawer.getByLabel('Route criterion')
    await run.click()
    await finished(page)
    await drawer.getByText('22,653 cities').waitFor()
    assert.ok(await from.locator('option').count() <= 40)
    assert.deepEqual(await cells(page), ['LIS', 'FCO', '180', '€160.00'])
    assert.match(await drawer.locator('.result-summary').innerText(), /0 connections · €160.00/)

    await criterion.selectOption('flight-fare')
    await finished(page)
    assert.deepEqual(await cells(page), ['LIS', 'MAD', '75', '€40.00', 'MAD', 'CIA', '145', '€55.00'])
    assert.match(await drawer.locator('.result-summary').innerText(), /LIS → MAD → CIA · 1 connection · €95.00/)
    await drawer.getByRole('button', { name: 'Graph view', exact: true }).click()
    assert.ok(await drawer.getByLabel('Route only').isChecked())
    await drawer.getByRole('button', { name: 'View query in console' }).click()
    const panel = page.locator('[data-developer-panel]')
    assert.match(await panel.innerText(), /Lisbon → Rome · Lowest fare/)
    await panel.getByText(/SELECT \* FROM directed_path_edges\(\s+flight_network, 'dijkstra'/).first().waitFor()
    await panel.getByRole('tab', { name: 'Timing', exact: true }).click()
    const phases = panel.getByRole('table', { name: 'Measured phases' })
    for (const label of ['Load airport catalog', 'Dijkstra · lowest fare', 'Read flight details']) {
      const row = phases.getByRole('row', { name: new RegExp(label) })
      assert.match(await row.innerText(), /ms|\bs\b/)
    }
    await panel.getByRole('button', { name: 'Edit query' }).click()
    await page.getByLabel('SQL editor').press('Control+Enter')
    await finished(page)
    assert.equal(await criterion.inputValue(), 'flight-fare')
    await from.selectOption('Rome')
    await drawer.getByText(/Already in Rome · 0 flights/).waitFor()
    await to.selectOption('Lisbon')
    await finished(page)
    assert.match(await drawer.locator('.result-summary').innerText(), /CIA → MAD → LIS · 1 connection · €110.00/)
    const search = drawer.getByRole('searchbox', { name: /Find a city or airport/ })
    await search.fill('qqxxxyyzz')
    await drawer.getByText('No matching city or airport.').waitFor()
    await search.fill('sao paulo')
    const saoPaulo = 'São Paulo · BR-SP'
    await from.selectOption(saoPaulo)
    await finished(page)
    await search.fill('MAD')
    await to.selectOption('Madrid')
    await finished(page)
    assert.match(await drawer.locator('.result-summary').innerText(), /GRU → JFK → MAD · 1 connection · €740.00/)
    await criterion.selectOption('flight-stops')
    await finished(page)
    assert.deepEqual(await cells(page), ['GRU', 'MAD', '640', '€810.00'])

    // A small non-capital airport and a Caribbean destination must work by code.
    await search.fill('USH')
    await from.selectOption('Ushuaia · AR-V')
    await finished(page)
    await search.fill('HAV')
    await to.selectOption('Havana · CU-03')
    await finished(page)
    assert.match(await drawer.locator('.result-summary').innerText(), /GRU → MEX/)
    await search.fill('YYZ')
    await to.selectOption('Toronto · CA-ON')
    await finished(page)
    assert.match(await drawer.locator('.result-summary').innerText(), /JFK/)

    // An imported city remains disconnected when its local legs are deleted.
    await search.fill('OSL')
    await to.selectOption('Oslo')
    await finished(page)
    await page.evaluate(async root => {
      const engine = await import(new URL('browser/docs-engine.js', root))
      await engine.query("DELETE FROM flight_network WHERE destination = 'OSL'")
    }, url)
    await criterion.selectOption('flight-fare')
    await drawer.getByText(/No flight route from Ushuaia · AR-V to Oslo/).waitFor()
    assert.equal(await drawer.locator('[data-table-explorer], [data-graph-explorer]').count(), 0)

    // A saved fare edit must drive planning after reload, without reinstalling the sample.
    await page.evaluate(async root => {
      const engine = await import(new URL('browser/docs-engine.js', root))
      await engine.query('UPDATE flight_network EDGES SET weight = 8000 WHERE route_id = 1')
    }, url)
    await page.reload()
    await run.click()
    await finished(page)
    await criterion.selectOption('flight-fare')
    await finished(page)
    assert.deepEqual(await cells(page), ['LIS', 'FCO', '180', '€80.00'])
    await drawer.getByRole('button', { name: 'Edit SQL', exact: true }).click()
    await page.getByLabel('SQL editor').fill('SELECT 42 AS answer')
    await page.getByLabel('SQL editor').press('Control+Enter')
    await finished(page)
    assert.deepEqual(await cells(page), ['42'])
  } finally { await page.close() }
})

test('fare history fits prior quotes in Wasm and the local GET caches and refreshes the selected file', async () => {
  const page = await browser.newPage({ viewport: { width: 390, height: 800 } })
  try {
    await page.goto(url + 'types/flight-fares/')
    const chart = page.locator('[data-example=fareHistory] [data-run]')
    const drawer = page.getByRole('dialog', { name: 'Data explorer' })
    await chart.click()
    await finished(page)
    await drawer.getByRole('region', { name: 'Fare history chart' }).locator('svg').first().waitFor()
    const dayFour = drawer.locator('tbody tr').nth(3)
    assert.deepEqual(await dayFour.locator('td').allTextContents().then(cells => cells.slice(1).map(s => s.trim())),
      ['2026-06-04', '1120', '60', '1080', '40'])
    await closeExplorer(page)

    const send = page.getByRole('button', { name: 'Send GET' })
    const advance = await controlWorkerClock(page, 'fare-db-worker.js')
    // The first GET after a reload opens and prepares the sample database.
    const endpointResponse = () => page.waitForResponse(
      response => response.url().endsWith('/api/latest-fare'), { timeout: 120000 })
    const [miss] = await Promise.all([endpointResponse(), send.click()])
    assert.ok(miss.fromServiceWorker())
    assert.match(await miss.headerValue('Server-Timing'), /^reddb;dur=[\d.]+$/)
    await drawer.getByText(/200 · Cache MISS/).waitFor()
    const json = drawer.getByRole('region', { name: 'Document visualization' }).locator('code')
    assert.equal(JSON.parse(await json.innerText()).fare_cents, 112800)
    await closeExplorer(page)
    await page.evaluate(async root => {
      const e = await import(new URL('browser/docs-engine.js', root))
      await e.query("INSERT INTO fare_ticks (metric, value, timestamp) VALUES ('GIG-LHR', 90000, 1780876800000000001)")
    }, url)
    await advance(29_999)
    const [hit] = await Promise.all([endpointResponse(), send.click()])
    assert.equal(await hit.headerValue('Server-Timing'), null)
    await drawer.getByText(/200 · Cache HIT/).waitFor()
    assert.equal(JSON.parse(await json.innerText()).fare_cents, 112800)
    await closeExplorer(page)
    await page.getByRole('button', { name: 'Refresh from RedDB' }).click()
    await drawer.getByText(/200 · Cache MISS/).waitFor()
    assert.equal(JSON.parse(await json.innerText()).fare_cents, 90000)
    await closeExplorer(page)
    const check = await page.evaluate(async () => {
      const response = await fetch('./api/latest-fare', { method: 'POST' })
      return [response.status, response.headers.get('Allow')]
    })
    assert.deepEqual(check, [405, 'GET'])
    const cdp = browser.browserType() === chromium ? await page.context().newCDPSession(page) : undefined
    await cdp?.send('Page.setWebLifecycleState', { state: 'frozen' })
    await cdp?.send('Page.setWebLifecycleState', { state: 'active' })
    await cdp?.detach()
    await advance(30_000)
    await send.click()
    await drawer.getByText(/200 · Cache MISS/).waitFor()
    await drawer.getByRole('button', { name: 'View query in console' }).click()
    await page.locator('[data-developer-panel]').getByText(/api\/latest-fare/).first().waitFor()
    await page.reload()
    const [reopened] = await Promise.all([endpointResponse(), send.click()])
    assert.ok(reopened.fromServiceWorker())
    assert.equal(reopened.status(), 200)
    assert.equal(await reopened.headerValue('X-Fare-Cache'), 'MISS')
    await drawer.getByText(/200 · Cache MISS/).waitFor()
    assert.equal(JSON.parse(await json.innerText()).fare_cents, 90000)
    const switched = await page.evaluate(async root => {
      const e = await import(new URL('browser/docs-engine.js', root))
      await e.restore(new File([await e.backup()], 'fare-copy.rdb'))
      const saved = (await e.query(e.latestFareSql)).rows
      await e.query("INSERT INTO fare_ticks (metric, value, timestamp) VALUES ('GIG-LHR', 81500, 1780876800000000002)")
      const get = async cache => {
        const res = await fetch('./api/latest-fare', { cache })
        return [res.status, res.headers.get('X-Fare-Cache'), await res.json()]
      }
      const fresh = await get('no-store')
      await e.query("DROP TIMESERIES fare_ticks")
      await e.query("CREATE TIMESERIES fare_ticks")
      return [saved, fresh, await get('reload')]
    }, url)
    assert.deepEqual(switched[0], [[{ $uint: '1780876800000000001' }, 90000]])
    assert.deepEqual(switched[1], [200, 'MISS', { route: 'GIG-LHR', quoted_at_ns: '1780876800000000002', quoted_at_ms: 1780876800000, fare_cents: 81500 }])
    assert.deepEqual(switched[2], [404, 'MISS', { error: 'No quotes for GIG-LHR' }])
  } finally { await page.close() }
})

test('restoring fare-only files preserves edits and deletions from both older schemas exactly once', async () => {
  const page = await browser.newPage()
  try {
    await page.goto(url + 'types/flight-fares/')
    for (const money of [false, true]) {
      const image = await createDatabaseImage(fileURLToPath(new URL('../', import.meta.url)), async db => {
        await db.query('CREATE TABLE flight_fare_quotes (quoted_at_ms INTEGER PRIMARY KEY, route TEXT, fare_cents INTEGER)')
        await db.query("INSERT INTO flight_fare_quotes VALUES (1780790400123, 'GIG-LHR', 1000), (1780790400124, 'GIG-LHR', 500)")
        if (money) {
          await db.query('CREATE TABLE flight_prices (quoted_at_ms INTEGER PRIMARY KEY, route TEXT, fare MONEY)')
          await db.query("INSERT INTO flight_prices VALUES (1780790400123, 'GIG-LHR', 'EUR 81.25')")
        } else {
          await db.query('UPDATE flight_fare_quotes SET fare_cents = 8125 WHERE quoted_at_ms = 1780790400123')
          await db.query('DELETE FROM flight_fare_quotes WHERE quoted_at_ms = 1780790400124')
        }
      })
      const expected = [['GIG-LHR', { $uint: '1780790400123000000' }, 8125, { currency: 'EUR' }]]
      await page.evaluate(async ({ bytes, root }) => {
        const engine = await import(new URL('browser/docs-engine.js', root))
        await engine.restore(new File([Uint8Array.from(bytes)], 'edited.rdb'))
      }, { bytes: Array.from(image), root: url })
      for (let attempt = 0; attempt < 2; attempt++) {
        assert.deepEqual(await page.evaluate(async root => {
          const engine = await import(new URL('browser/docs-engine.js', root))
          return (await engine.query('SELECT metric, timestamp, value, tags FROM fare_ticks')).rows
        }, url), expected)
        assert.deepEqual(await page.evaluate(async root => {
          const engine = await import(new URL('browser/docs-engine.js', root))
          return (await Promise.all([engine.latestFare(false), engine.latestFare(false)])).map(reply => reply.cache)
        }, url), ['MISS', 'HIT'])
        if (!attempt) await page.reload()
      }
    }
  } finally { await page.close() }
})

test('clicking a quote or airport in the article reads its current native value into the drawer', async () => {
  const page = await browser.newPage({ viewport: { width: 390, height: 800 } })
  try {
    await page.goto(url + 'types/flight-fares/')
    await page.getByRole('button', { name: 'Load daily quotes' }).click()
    await page.getByRole('button', { name: 'Create local database' }).click()
    const quotes = page.locator('[data-native-values=fareHistory]')
    const price = quotes.getByRole('button', { name: /06-01.*1,080.00/ })
    await price.waitFor({ timeout: 120000 })
    await page.evaluate(async root => {
      const e = await import(new URL('browser/docs-engine.js', root))
      await e.query("INSERT INTO fare_ticks (metric, value, timestamp) VALUES ('GIG-LHR', 108025, 1780272000000000000)")
    }, url)
    await price.click()
    const money = page.getByRole('region', { name: 'Native TIMESERIES value' }).locator('code')
    assert.deepEqual(JSON.parse(await money.innerText()), { metric: 'GIG-LHR', timestamp: { $uint: '1780272000000000000' }, value: 108025, tags: null })
    await closeExplorer(page)
    const slider = quotes.getByRole('slider')
    await slider.hover()
    const tooltip = quotes.locator('[data-chart-hover-tooltip]')
    await tooltip.waitFor()
    assert.match(await tooltip.innerText(), /€/)
    assert.equal(await tooltip.evaluate(node => getComputedStyle(node).pointerEvents), 'none')
    await slider.focus()
    await slider.press('Home')
    await slider.press('Enter')
    assert.equal(JSON.parse(await money.innerText()).value, 108025)
    await closeExplorer(page)
    await page.getByRole('button', { name: 'Load airport map' }).click()
    const map = page.locator('[data-native-values=coordinates]')
    const pin = map.locator('[data-mark-id=LHR]')
    await pin.waitFor()
    assert.equal(await map.locator('[data-mark-id]').count(), 8)
    await page.evaluate(async root => {
      const e = await import(new URL('browser/docs-engine.js', root))
      await e.query("UPDATE flight_airport_points SET position = '51.472,-0.454' WHERE code = 'LHR'")
    }, url)
    await pin.press('Enter')
    const point = page.getByRole('region', { name: 'Native GEOPOINT value' }).locator('code')
    assert.equal(await point.innerText(), '51.472000,-0.454000')
    await closeExplorer(page)
    await map.locator('[data-mark-id=MCO] circle').last().click()
    assert.equal(await point.innerText(), '28.429000,-81.309000')
    await page.getByRole('button', { name: 'View query in console' }).click()
    await page.getByRole('region', { name: 'Request list', exact: true }).getByText(/position FROM flight_airport_points WHERE code = 'MCO'/).first().waitFor()
  } finally { await page.close() }
})

test('a restored airport file resumes its migration and keeps edits and deletions after reload', async () => {
  const image = await createDatabaseImage(fileURLToPath(new URL('../', import.meta.url)), async db => {
    await db.query('CREATE TABLE flight_sample_import (step TEXT PRIMARY KEY)')
    await db.query("INSERT INTO flight_sample_import VALUES ('routes-v1'),('airport-guides-v2'),('native-flight-values-v1'),('airport-locales-v1')")
    await db.query('CREATE TABLE flight_prices (quoted_at_ms INTEGER PRIMARY KEY, route TEXT, fare MONEY)')
    await db.query('CREATE TABLE flight_airports (code TEXT PRIMARY KEY)')
    await db.query("INSERT INTO flight_airports (code) VALUES ('LIS'),('FCO')")
    await db.query('CREATE TABLE flight_routes (id INTEGER PRIMARY KEY, origin TEXT, destination TEXT, minutes INTEGER, fare_cents INTEGER)')
    await db.query("INSERT INTO flight_routes (id, origin, destination, minutes, fare_cents) VALUES (1,'LIS','FCO',180,8080)")
    await db.query('CREATE TABLE flight_airport_guides (airport_code TEXT PRIMARY KEY, guide JSON)')
    await db.query('INSERT INTO flight_airport_guides VALUES ($1, JSON_PARSE($2)),($3, JSON_PARSE($4))',
      ['LIS', '{"arrival":{"meeting_point":"Edited gate"}}', 'FCO', '{"arrival":{}}'])
    await db.query("DELETE FROM flight_airport_guides WHERE airport_code='FCO'")
    await db.query('CREATE TABLE flight_countries (code TEXT PRIMARY KEY, name TEXT)')
    await db.query("INSERT INTO flight_countries (code,name) VALUES ('PT','Edited country')")
  }, async db => {
    await assert.rejects(migrateFlightModels({ query(sql, params) {
      if (sql.startsWith('INSERT INTO country_names')) throw new Error('interrupted')
      return db.query(sql, params)
    } }), /interrupted/)
  })
  const page = await browser.newPage()
  try {
    await page.goto(url)
    await page.evaluate(async ({ bytes, root }) => {
      const engine = await import(new URL('browser/docs-engine.js', root))
      await engine.restore(new File([Uint8Array.from(bytes)], 'edited-airports.rdb'))
    }, { bytes: Array.from(image), root: url })
    const query = sql => page.evaluate(async ({ sql, root }) => {
      const engine = await import(new URL('browser/docs-engine.js', root))
      return (await engine.query(sql)).rows
    }, { sql, root: url })
    for (let attempt = 0; attempt < 2; attempt++) {
      assert.deepEqual(await query("SELECT name,model FROM red.collections WHERE name IN ('flight_network','airport_guides','country_names') ORDER BY name"),
        [['airport_guides', 'document'], ['country_names', 'kv'], ['flight_network', 'graph']])
      assert.deepEqual(await query("SELECT fare_cents FROM flight_network WHERE label='flight'"), attempt ? [] : [[8080]])
      assert.deepEqual(await query('SELECT key,value FROM country_names'), [['PT', 'Edited country']])
      assert.deepEqual(await query('SELECT airport_code,guide.arrival.meeting_point FROM airport_guides'), [['LIS', 'Edited gate']])
      assert.deepEqual(await query('SELECT id FROM flight_routes'), [[1]])
      if (!attempt) {
        await query('DELETE FROM flight_network WHERE route_id=1')
        await page.reload()
      }
    }
  } finally { await page.close() }
})

test('a migration retry leaves a conflicting local collection intact', async () => {
  await createDatabaseImage(fileURLToPath(new URL('../', import.meta.url)), async db => {
    await db.query('CREATE TABLE flight_sample_import (step TEXT PRIMARY KEY)')
    await db.query("INSERT INTO flight_sample_import VALUES ('native-flight-models-started-v1')")
    await db.query('CREATE TABLE country_names (note TEXT)')
    await db.query("INSERT INTO country_names VALUES ('local data')")
  }, async db => {
    await assert.rejects(migrateFlightModels(db), /existing collection: country_names/)
    assert.deepEqual((await db.query('SELECT note FROM country_names')).rows, [['local data']])
    assert.deepEqual((await db.query("SELECT name FROM red.collections WHERE name='flight_network'")).rows, [])
  })
})

test('collection picker opens graph, document, key–value, table, map and time series views from local data', async () => {
  const page = await browser.newPage()
  try {
    await page.goto(url + 'guide/getting-started/')
    await page.getByRole('button', { name: 'Explore data' }).click()
    await page.getByRole('button', { name: 'Create local database' }).click()
    const picker = page.getByLabel('Collection', { exact: true })
    await picker.waitFor()
    const group = name => picker.locator('option').evaluateAll((options, name) =>
      options.find(option => option.value === name)?.parentElement.label, name)
    for (const [name, model] of [
      ['flight_network', 'graph'], ['airport_guides', 'document'], ['country_names', 'kv'], ['flight_routes', 'table'],
      ['stations', 'table'], ['flight_airport_points', 'table'], ['fare_ticks', 'time_series'],
    ]) {
      assert.equal(await group(name), 'Model · ' + model, name)
      assert.equal(await picker.locator('option[value=' + name + ']').textContent(), name + ' · ' + model)
    }

    await picker.selectOption('flight_network')
    await page.locator('[data-graph-explorer]').waitFor()
    await page.getByRole('button', { name: 'Table view' }).click()
    assert.ok((await cells(page)).length > 0)
    await picker.selectOption('airport_guides')
    await page.getByLabel('Document', { exact: true }).selectOption({ label: 'GIG' })
    const fields = page.getByRole('tree', { name: 'Document fields' })
    await fields.getByRole('treeitem', { name: 'arrival', exact: true }).press('ArrowRight')
    await fields.getByText('meeting_point: "Mosaic wall"', { exact: true }).waitFor()
    await picker.selectOption('country_names')
    const brazil = page.locator('[data-description-item]').filter({ has: page.getByText('BR', { exact: true }) })
    assert.equal(await brazil.locator('dd').innerText(), 'Brazil')

    await picker.selectOption('flight_airport_points')
    await page.getByRole('region', { name: 'Airport map' }).locator('[data-mark-id]').first().waitFor()
    await picker.selectOption('fare_ticks')
    await page.getByRole('region', { name: 'Fare history chart' }).getByRole('slider').waitFor()

    await page.evaluate(async root => {
      const e = await import(new URL('browser/docs-engine.js', root))
      await e.query('CREATE TABLE my_pairs ("key" TEXT PRIMARY KEY, "value" TEXT)')
      await e.query('CREATE KV my_kv')
      await e.query('CREATE TABLE my_notes (id INTEGER PRIMARY KEY, note TEXT)')
    }, url)
    await page.getByRole('button', { name: 'Refresh collections' }).click()
    await picker.locator('option[value=my_pairs]').waitFor({ state: 'attached' })
    assert.equal(await group('my_notes'), 'Model · table')
    assert.equal(await group('my_pairs'), 'Model · table')
    await picker.selectOption('my_kv')
    await page.getByRole('region', { name: 'Key–value visualization' }).getByText('This collection is empty.').waitFor()
    // Hold a query against the open database after setup progress has ended.
    const resume = await page.evaluateHandle(() => {
      const post = Worker.prototype.postMessage
      let send
      Worker.prototype.postMessage = function (message, ...args) {
        if (message.params?.method !== 'query') return post.call(this, message, ...args)
        Worker.prototype.postMessage = post
        send = () => post.call(this, message, ...args)
      }
      return () => send()
    })
    await picker.selectOption('stations')
    const pending = page.locator('dialog [data-skeleton][data-shape=table]')
    await pending.waitFor()
    assert.equal(await page.getByText('Running your query…', { exact: true }).count(), 1)
    assert.equal(await pending.getAttribute('aria-hidden'), 'true')
    await resume.evaluate(send => send())
    await page.locator('[data-table-explorer]').waitFor()
    assert.equal(await pending.count(), 0)
    assert.ok((await cells(page)).includes('Harbor'))
  } finally { await page.close() }
})

test('reading the docs and previewing setup do not install the labs or download database files', async () => {
  for (const path of ['guide/getting-started/', 'algorithms/', 'types/flight-fares/']) {
    const page = await browser.newPage()
    const downloads = []
    page.context().on('request', request => {
      if (/flight-sample|flight-directory-|\.wasm$|fare-api-worker/.test(request.url())) downloads.push(request.url())
    })
    try {
      await page.goto(url + path)
      await page.getByRole('button', { name: 'Explore data' }).click()
      await page.getByRole('button', { name: 'Create local database' }).waitFor()
      assert.deepEqual(downloads, [], path)
      assert.equal(await page.evaluate(async () => (await navigator.serviceWorker.getRegistrations()).length), 0)
    } finally { await page.close() }
  }
})

test('old browser bookmarks use the reader console and drawer without creating a sample', async () => {
  const page = await browser.newPage()
  try {
    await page.goto(url + 'browser/')
    await page.waitForURL(url + 'lab/#sql-editor')
    assert.equal(await page.locator('html').getAttribute('lang'), 'en')
    assert.equal(await page.locator('a[href$="browser/"]').count(), 0)
    const editor = page.getByLabel('SQL editor')
    await editor.waitFor()
    await page.getByRole('tab', { name: 'Local database' }).click()
    await page.getByRole('button', { name: 'New empty database' }).click()
    await page.getByText('Empty database opened.').waitFor()
    const file = await page.getByRole('combobox', { name: 'Database', exact: true }).inputValue()
    assert.match(file, /^reddb-docs-local-/)
    await page.getByRole('tab', { name: 'Queries' }).click()
    await editor.fill('SELECT $1 AS answer')
    await page.getByLabel('Parameters (JSON array)').fill('[42]')
    await editor.press('Control+Enter')
    await finished(page, { createSample: false })
    assert.deepEqual(await cells(page), ['42'])
    await page.getByRole('button', { name: 'JSON view' }).click()
    assert.deepEqual(JSON.parse(await page.locator('.json-document').innerText()).rows, [[42]])
    await closeExplorer(page)
    assert.deepEqual(await page.evaluate(async root => (await import(new URL('browser/docs-engine.js', root))).files(), url), [file])
    const worker = await (await fetch(url + 'browser/service-worker.js')).text()
    assert.match(worker, /registration\.unregister\(\)/)
    assert.doesNotMatch(worker, /getDirectory|removeEntry/)
  } finally { await page.close() }
})

test('an existing playground file is offered by name and opens only after selection', async () => {
  const page = await browser.newPage()
  try {
    const legacy = 'reddb-browser-sql-playground-v1'
    await page.goto(url + 'lab/#sql-editor')
    const editor = page.getByLabel('SQL editor')
    await editor.fill('CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)')
    await editor.press('Control+Enter')
    await page.getByRole('button', { name: 'Start with an empty database' }).click()
    await finished(page, { createSample: false })
    await closeExplorer(page)
    await page.evaluate(async ({ root, legacy }) => {
      const engine = await import(new URL('browser/docs-engine.js', root))
      await engine.query("INSERT INTO notes (id, body) VALUES (1, 'saved locally')")
      const bytes = await engine.backup()
      await engine.closeFile()
      const directory = await (await navigator.storage.getDirectory()).getDirectoryHandle('reddb-browser')
      const file = await directory.getFileHandle(legacy + '.rdb', { create: true })
      const writer = await file.createWritable()
      await writer.write(bytes)
      await writer.close()
      await directory.getFileHandle('unrelated.rdb', { create: true })
    }, { root: url, legacy })
    await page.goto(url + 'browser/')
    await page.waitForURL(url + 'lab/#sql-editor')
    await editor.waitFor()
    await page.getByRole('button', { name: 'Explore data' }).click()
    await page.getByRole('button', { name: 'Create local database' }).waitFor()
    await closeExplorer(page)
    await page.getByRole('tab', { name: 'Local database' }).click()
    const database = page.getByRole('combobox', { name: 'Database', exact: true })
    assert.equal(await database.inputValue(), '')
    assert.equal(await database.locator('option[value="unrelated"]').count(), 0)
    await database.selectOption(legacy)
    await page.getByText('Database opened.').waitFor()
    await page.getByRole('tab', { name: 'Queries' }).click()
    await editor.fill('SELECT body FROM notes')
    await editor.press('Control+Enter')
    await finished(page, { createSample: false })
    assert.deepEqual(await cells(page), ['saved locally'])
  } finally { await page.close() }
})

test('offline installers leave the airport sample for explicit database setup', async () => {
  for (const path of ['algorithms/fare-api-worker.js', 'types/flight-fares/fare-api-worker.js', 'lab/rest/fare-api-worker.js']) {
    const response = await fetch(new URL(path, url))
    assert.ok(response.ok, path)
    const script = await response.text()
    assert.ok(!script.includes('flight-sample.rdb'), path)
    const install = script.split('\n').find(line => line.startsWith('const assets = '))
    assert.ok(install && !install.includes('/assets/syntax/'), path)
    assert.match(script, /const syntaxFiles = .*\/assets\/syntax\/javascript-/, path)
  }
})

test('confirmed setup installs the complete flight database before a city or graph is selected', async () => {
  const page = await browser.newPage()
  try {
    await page.goto(url + 'guide/getting-started/')
    await page.getByRole('button', { name: 'Explore data' }).click()
    await page.getByRole('button', { name: 'Create local database' }).click()
    await page.getByLabel('Collection', { exact: true }).waitFor()
    const bytes = await page.evaluate(() => performance.getEntriesByType('resource')
      .find(entry => entry.name.includes('flight-sample.rdb-'))?.decodedBodySize)
    assert.ok(bytes > 0 && bytes < 10_000_000, 'expected a compact flight sample, received ' + bytes + ' bytes')
    const counts = root => page.evaluate(async root => {
      const engine = await import(new URL('browser/docs-engine.js', root))
      const counts = []
      for (const source of ['country_names', 'flight_cities', 'flight_airports', 'flight_airport_locations', 'flight_airport_points',
        'flight_network WHERE route_id IS NULL', "flight_network WHERE label='flight'", 'airport_guides']) {
        counts.push((await engine.query('SELECT COUNT(*) FROM ' + source)).rows[0][0])
      }
      return counts
    }, root)
    assert.deepEqual(await counts(url), [102, 22653, 36107, 36107, 36107, 36107, 72220, 8])
    await page.reload()
    await page.route('**/flight-directory*.json', route => route.abort())
    await page.route('**/flight-sample*.gz', route => route.abort())
    assert.deepEqual(await counts(url), [102, 22653, 36107, 36107, 36107, 36107, 72220, 8])
  } finally { await page.close() }
})

test('a silent database worker times out and the same explorer can retry setup', async () => {
  const page = await browser.newPage()
  try {
    await page.clock.install()
    await page.goto(url + 'guide/getting-started/')
    await page.getByRole('button', { name: 'Explore data' }).click()
    const create = page.getByRole('button', { name: 'Create local database' })
    await create.waitFor()
    await page.evaluate(() => {
      const post = Worker.prototype.postMessage
      Worker.prototype.postMessage = function (message, ...args) {
        if (message.method !== 'openEmbedded') return post.call(this, message, ...args)
        Worker.prototype.postMessage = post
        const terminate = this.terminate.bind(this)
        this.terminate = () => { window.stalledWorkerStopped = true; terminate() }
        window.stalledWorkerStarted = true
      }
    })
    await create.click()
    await page.waitForFunction(() => window.stalledWorkerStarted)
    await page.clock.fastForward(10000)
    await page.getByText(/Opening the airport database/).waitFor({ timeout: 3000 })
    await page.clock.fastForward(120000)
    await page.getByRole('alert').filter({ hasText: 'did not respond' }).waitFor({ timeout: 3000 })
    assert.equal(await page.evaluate(() => window.stalledWorkerStopped), true)
    await create.click()
    await page.getByLabel('Collection', { exact: true }).waitFor({ timeout: 120000 })
    assert.deepEqual(await page.evaluate(async root => (await import(new URL('browser/docs-engine.js', root))).files(), url), ['reddb-docs-samples-v1-1'])
  } finally { await page.close() }
})

test('setup stops retrying when consecutive new database names are locked', async () => {
  const page = await browser.newPage()
  try {
    await page.goto(url + 'guide/getting-started/')
    await page.getByRole('button', { name: 'Explore data' }).click()
    await page.evaluate(() => Promise.all([1, 2, 3].map(slot => new Promise(held => {
      void navigator.locks.request('reddb-browser:reddb-docs-samples-v1-' + slot, () => {
        held()
        return new Promise(() => {})
      })
    }))))
    await page.getByRole('button', { name: 'Create local database' }).click()
    await page.getByRole('alert').filter({ hasText: 'another tab' }).waitFor({ timeout: 10000 })
    assert.deepEqual(await page.evaluate(async root => (await import(new URL('browser/docs-engine.js', root))).files(), url), [])
  } finally { await page.close() }
})

test('a first-time itinerary recovers from an interrupted sample download after one confirmation', async () => {
  const page = await browser.newPage()
  try {
    await page.goto(url + 'algorithms/#lisbon-to-rome')
    await page.locator('[data-example=itinerary] [data-run]').click()
    const drawer = page.getByRole('dialog', { name: 'Data explorer' })
    await drawer.getByRole('button', { name: 'Create local database' }).waitFor()
    await page.evaluate(() => {
      const fetch = window.fetch
      window.sampleRequests = []
      window.fetch = async (input, init) => {
        const request = new Request(input, init)
        if (!/flight-sample.*\.gz$/.test(request.url)) return fetch(input, init)
        window.sampleRequests.push(request.cache)
        if (window.sampleRequests.length > 1) return fetch(input, init)
        const transfer = new AbortController()
        const response = await fetch(request, { signal: transfer.signal })
        transfer.abort()
        return response
      }
    })
    await drawer.getByRole('button', { name: 'Create local database' }).click()
    const result = drawer.getByText(/LIS → FCO · 0 connections · €160.00/)
    await result.or(drawer.locator('.tool-error')).waitFor({ timeout: 120000 })
    assert.deepEqual(await drawer.locator('.tool-error').allTextContents(), [])
    assert.deepEqual(await page.evaluate(() => window.sampleRequests), ['default', 'no-store'])
    assert.deepEqual(await page.evaluate(async root => (await import(new URL('browser/docs-engine.js', root))).files(), url), ['reddb-docs-samples-v1-1'])
  } finally { await page.close() }
})

test('a missing remembered file requires confirmation, retries a failed download, then reconnects on reload', async () => {
  const page = await browser.newPage()
  try {
    const sample = 'reddb-docs-samples-v1-3'
    await page.goto(url + 'guide/getting-started/')
    await page.evaluate(name => sessionStorage.setItem('reddb-docs-selected-database', name), sample)
    await page.reload()
    const downloads = []
    page.on('request', req => { if (/flight-sample.*\.gz/.test(req.url())) downloads.push(req.url()) })
    const files = () => page.evaluate(async root => (await import(new URL('browser/docs-engine.js', root))).files(), url)
    const open = () => page.getByRole('button', { name: 'Explore data' }).click()
    const create = page.getByRole('button', { name: 'Create local database' })
    await open()
    await create.waitFor()
    assert.deepEqual(await files(), [])
    assert.equal(downloads.length, 0)
    await closeExplorer(page)
    await open()
    await page.route('**/flight-sample*.gz', route => route.fulfill({ status: 503 }), { times: 1 })
    await create.click()
    await page.getByRole('alert').filter({ hasText: 'Could not download' }).waitFor()
    assert.deepEqual(await files(), [])
    let release
    const blocked = new Promise(resolve => { release = resolve })
    await page.route('**/flight-sample*.gz', async route => { await blocked; await route.continue() }, { times: 1 })
    await create.click()
    try {
      const progress = page.getByRole('progressbar', { name: 'Downloading the airport sample…' })
      await progress.waitFor()
      assert.equal(await progress.getAttribute('aria-valuemax'), '1')
    } finally { release() }
    const collection = page.getByLabel('Collection', { exact: true })
    await collection.waitFor()
    const installed = await files()
    assert.equal(installed.length, 1)
    await page.reload()
    // Hold the previous page's file lock until the replacement page starts reconnecting.
    await page.evaluate(name => new Promise(held => {
      void navigator.locks.request('reddb-browser:' + name, () => new Promise(resolve => {
        window.releasePreviousPage = resolve
        held()
      }))
    }), installed[0])
    await open()
    await page.getByRole('progressbar', { name: 'Waiting for the previous connection to close…' }).waitFor()
    await page.evaluate(() => window.releasePreviousPage())
    await collection.waitFor()
    assert.deepEqual(await files(), installed)
    assert.equal(downloads.length, 2)
  } finally { await page.close() }
})

test('the reader scrolls example actions and the footer above the resized console and mobile dock', async () => {
  const page = await browser.newPage({ viewport: { width: 1280, height: 720 } })
  try {
    await page.goto(url + 'guide/collection-models/airports/')
    await page.getByRole('button', { name: /Developer Console/ }).click()
    const panel = page.locator('[data-developer-panel]')
    const handle = panel.getByRole('separator', { name: 'Resize developer panel' })
    const initial = await panel.boundingBox()
    await handle.press('ArrowUp')
    assert.ok((await panel.boundingBox()).height > initial.height)
    for (const width of [1280, 390]) {
      await page.setViewportSize({ width, height: 720 })
      if (width === 390) await page.locator('[data-bottom-navigation]').waitFor()
      await page.waitForFunction(() => {
        const panel = document.querySelector('#docs-tools').shadowRoot.querySelector('[data-developer-panel]')
        const padding = parseFloat(getComputedStyle(document.documentElement).scrollPaddingBottom)
        return Math.abs(panel.getBoundingClientRect().top + padding - innerHeight) <= 1
      })
      for (const target of [page.locator('[data-example=airport] [data-run]'), page.locator('.reading footer')]) {
        await target.evaluate(el => el.scrollIntoView({ block: 'end' }))
        const box = await target.boundingBox()
        assert.ok(box.y + box.height <= (await panel.boundingBox()).y + 1)
      }
    }
  } finally { await page.close() }
})

test('canceling setup from a stored example leaves the database and the query history empty', async () => {
  const page = await browser.newPage()
  try {
    await page.goto(url + 'guide/collection-models/airports/')
    const run = page.locator('[data-example=airport] [data-run]')
    await run.click()
    await page.getByRole('button', { name: 'Create local database' }).waitFor()
    await closeExplorer(page)
    await page.getByRole('button', { name: /Developer Console/ }).click()
    await page.getByText('0 queries this session').waitFor()
    await run.click()
    await finished(page)
    assert.deepEqual(await cells(page), ['LIS', 'Lisbon', 'Lisbon Humberto Delgado Airport'])
    await closeExplorer(page)
    await page.getByText('1 query this session').waitFor()
  } finally { await page.close() }
})

test('native value migration copies the existing rows once, preserving edits and deletions', async () => {
  await createDatabaseImage(fileURLToPath(new URL('../', import.meta.url)), async db => {
    const tables = new Set(['flight_sample_import', 'flight_airport_locations', 'flight_fare_quotes'])
    await db.query('CREATE TABLE flight_sample_import (step TEXT PRIMARY KEY)')
    await db.query("INSERT INTO flight_sample_import VALUES ('routes-v1'), ('fare-quotes-v1'), ('airport-guides-v2'), ('airport-locales-v1')")
    await db.query('CREATE TABLE flight_fare_quotes (quoted_at_ms INTEGER PRIMARY KEY, route TEXT, fare_cents INTEGER)')
    await db.query("INSERT INTO flight_fare_quotes VALUES (1, 'GIG-LHR', 12345), (2, 'GIG-LHR', 0)")
    await db.query('CREATE TABLE flight_airport_locations (code TEXT PRIMARY KEY, latitude FLOAT, longitude FLOAT)')
    await db.query("INSERT INTO flight_airport_locations VALUES ('MCO', 28.429, -81.309)")
    const upgrade = () => populateFlights(db, tables, () => assert.fail('must use the local coordinates'))
    await upgrade()
    assert.deepEqual((await db.query('SELECT fare FROM flight_prices ORDER BY quoted_at_ms')).rows, [
      [{ asset_code: 'EUR', minor_units: 12345, scale: 2 }], [{ asset_code: 'EUR', minor_units: 0, scale: 0 }],
    ])
    assert.deepEqual((await db.query('SELECT code, position FROM flight_airport_points')).rows, [['MCO', '28.429000,-81.309000']])
    await db.query("DELETE FROM flight_prices WHERE quoted_at_ms = 1")
    await db.query("DELETE FROM flight_airport_points WHERE code = 'MCO'")
    await upgrade()
    assert.deepEqual((await db.query('SELECT quoted_at_ms FROM flight_prices')).rows, [[2]])
    assert.deepEqual((await db.query('SELECT code FROM flight_airport_points')).rows, [])
  })
})

test('an existing network gains guides once and keeps local changes', async () => {
  await createDatabaseImage(fileURLToPath(new URL('../', import.meta.url)), async db => {
    const tables = new Set(['flight_sample_import', 'flight_airports', 'flight_airport_guides'])
    const readDirectory = () => assert.fail('the network has already been imported')
    await db.query('CREATE TABLE flight_sample_import (step TEXT PRIMARY KEY)')
    await db.query("INSERT INTO flight_sample_import VALUES ('places-v1'), ('routes-v1')")
    await db.query('CREATE TABLE flight_airports (code TEXT PRIMARY KEY)')
    await db.query("INSERT INTO flight_airports VALUES ('LIS'), ('MAD')")
    await db.query('CREATE TABLE flight_airport_guides (airport_code TEXT PRIMARY KEY, guide JSON NOT NULL)')
    await db.query('INSERT INTO flight_airport_guides VALUES ($1, JSON_PARSE($2))', ['LIS', '{"arrival":{"meeting_point":"Gate 7"}}'])

    const guides = 'SELECT airport_code, guide.arrival.meeting_point FROM flight_airport_guides ORDER BY airport_code'
    await populateFlights(db, tables, readDirectory)
    assert.deepEqual((await db.query(guides)).rows, [['LIS', 'Gate 7'], ['MAD', 'Orange desk']])
    await db.query("DELETE FROM flight_airport_guides WHERE airport_code = 'MAD'")
    await populateFlights(db, tables, readDirectory)
    assert.deepEqual((await db.query(guides)).rows, [['LIS', 'Gate 7']])
  })
})

test('an existing network gains typed country codes once for airports it still has', async () => {
  await createDatabaseImage(fileURLToPath(new URL('../', import.meta.url)), async db => {
    const tables = new Set(['flight_sample_import', 'flight_airports'])
    const readDirectory = () => assert.fail('country codes can be added to the existing network')
    await db.query('CREATE TABLE flight_sample_import (step TEXT PRIMARY KEY)')
    await db.query("INSERT INTO flight_sample_import VALUES ('routes-v1'), ('airport-guides-v2'), ('fare-quotes-v1')")
    await db.query('CREATE TABLE flight_airports (code TEXT PRIMARY KEY)')
    await db.query("INSERT INTO flight_airports VALUES ('GIG'), ('LHR')")
    await populateFlights(db, tables, readDirectory)
    const sql = 'SELECT airport_code, alpha2, alpha3, local_currency FROM flight_airport_locales ORDER BY airport_code'
    assert.deepEqual((await db.query(sql)).rows, [['GIG', 'BR', 'BRA', 'BRL'], ['LHR', 'GB', 'GBR', 'GBP']])
    for (const [alpha2, alpha3, error] of [['BRA', 'BRA', /alpha2/], ['BR', 'BR1', /alpha3/]]) {
      await assert.rejects(db.query('INSERT INTO flight_airport_locales VALUES ($1, $2, $3, $4)', ['TEST', alpha2, alpha3, 'BRL']), error)
    }
    await db.query("DELETE FROM flight_airport_locales WHERE airport_code = 'GIG'")
    await populateFlights(db, tables, readDirectory)
    assert.deepEqual((await db.query(sql)).rows, [['LHR', 'GB', 'GBR', 'GBP']])
  })
})

test('the next guide version preserves an edited guide and an earlier deletion', async () => {
  await createDatabaseImage(fileURLToPath(new URL('../', import.meta.url)), async db => {
    const tables = new Set(['flight_sample_import', 'flight_airports', 'flight_airport_guides'])
    const readDirectory = () => assert.fail('a guide upgrade should reuse the local airports')
    await db.query('CREATE TABLE flight_sample_import (step TEXT PRIMARY KEY)')
    await db.query("INSERT INTO flight_sample_import VALUES ('routes-v1'), ('airport-guides-v1')")
    await db.query('CREATE TABLE flight_airports (code TEXT PRIMARY KEY)')
    await db.query("INSERT INTO flight_airports VALUES ('LIS'), ('GRU'), ('GIG'), ('MCO'), ('LHR')")
    await db.query('CREATE TABLE flight_airport_guides (airport_code TEXT PRIMARY KEY, guide JSON NOT NULL)')
    await db.query('INSERT INTO flight_airport_guides VALUES ($1, JSON_PARSE($2))', ['GRU', '{"arrival":{"meeting_point":"Gate 7"}}'])
    await populateFlights(db, tables, readDirectory)
    const points = 'SELECT airport_code, guide.arrival.meeting_point FROM flight_airport_guides ORDER BY airport_code'
    assert.deepEqual((await db.query(points)).rows, [
      ['GIG', 'Mosaic wall'], ['GRU', 'Gate 7'], ['LHR', 'Clock tower'], ['MCO', 'Orange fountain'],
    ])
    await db.query("DELETE FROM flight_airport_guides WHERE airport_code = 'MCO'")
    await populateFlights(db, tables, readDirectory)
    assert.deepEqual((await db.query(points)).rows.map(row => row[0]), ['GIG', 'GRU', 'LHR'])
  })
})

test('the expanded directory extends an existing flight database while preserving local fares and cities', async () => {
  const page = await browser.newPage()
  try {
    await page.goto(url + 'algorithms/#lisbon-to-rome')
    const image = await createDatabaseImage(fileURLToPath(new URL('../', import.meta.url)), async db => {
      // Restore an actual pre-expansion RedDB file with a local fare and a custom airport.
      for (const sql of [
        'CREATE TABLE flight_countries (code TEXT PRIMARY KEY, name TEXT NOT NULL)',
        'CREATE TABLE flight_cities (name TEXT PRIMARY KEY, country_code TEXT NOT NULL, is_capital BOOLEAN NOT NULL)',
        'CREATE TABLE flight_airports (code TEXT PRIMARY KEY, city TEXT NOT NULL, name TEXT NOT NULL)',
        'CREATE TABLE flight_routes (id INTEGER PRIMARY KEY, origin TEXT NOT NULL, destination TEXT NOT NULL, minutes INTEGER NOT NULL, fare_cents INTEGER NOT NULL)',
        "INSERT INTO flight_airports VALUES ('LIS','Lisbon','Lisbon'),('FCO','Rome','Fiumicino'),('ZZZ','My City','Test Airport')",
        "INSERT INTO flight_routes VALUES (1,'LIS','FCO',180,8800),(100,'ZZZ','LIS',40,2400)"
      ]) await db.query(sql)
    })
    await page.evaluate(async ({ root, bytes }) => {
      const engine = await import(new URL('browser/docs-engine.js', root))
      await engine.restore(new File([Uint8Array.from(bytes)], 'legacy.rdb'))
    }, { root: url, bytes: [...image] })
    await page.locator('[data-example=itinerary] [data-run]').click()
    await finished(page)
    assert.deepEqual(await cells(page), ['LIS', 'FCO', '180', '€88.00'])
    const drawer = page.getByRole('dialog', { name: 'Data explorer' })
    await drawer.getByRole('searchbox', { name: /Find a city or airport/ }).fill('my city')
    await drawer.getByLabel('Departure city').selectOption('My City')
    await finished(page)
    assert.match(await drawer.locator('.result-summary').innerText(), /ZZZ → LIS → FCO · 1 connection · €112.00/)
  } finally { await page.close() }
})

test('the prerendered SQL block preserves executable text and escapes literal HTML', async () => {
  const { renderDocsHero } = await import('../scripts/render-docs-hero.mjs')
  const { editorial } = await renderDocsHero({ getStarted: '/guide/getting-started/', signup: '/signup/' })
  const sql = "select r.from, 'O''Hare <T1> & Gate', 1.5e-2 -- WHERE\n/* LIMIT 5 */"
  const page = await browser.newPage({ javaScriptEnabled: false })
  try {
    await page.setContent(editorial({ kind: 'code', language: 'sql', html: sql }))
    const code = page.locator('pre code')
    assert.equal(await code.textContent(), sql)
    assert.equal(await code.locator('t1').count(), 0)
    const tokens = await code.locator('[data-code-token]:not([data-code-token=text])').evaluateAll(spans =>
      spans.map(el => [el.dataset.codeToken, el.textContent]))
    assert.deepEqual(tokens, [
      ['keyword', 'select'], ['string', "'O''Hare <T1> & Gate'"], ['number', '1.5e-2'],
      ['comment', '-- WHERE'], ['comment', '/* LIMIT 5 */'],
    ])
  } finally { await page.close() }
})

test('SQL is highlighted in the static guides, reference and runnable examples', async () => {
  const page = await browser.newPage({ javaScriptEnabled: false })
  try {
    const sql = page.locator('article [data-code-block][data-language=sql] code')
    for (const path of [...collectionArticles, 'guide/queues/']) {
      await page.goto(url + path)
      for (const block of await sql.all()) assert.ok(await block.locator('[data-code-token=keyword]').count() > 0, path)
      assert.equal(await page.locator('article [data-code-block]:not([data-language]) [data-code-token]').count(), 0, path)
    }
    await page.goto(url + collectionRoot + 'graphs/')
    const graph = sql.filter({ hasText: 'CREATE GRAPH' })
    const colors = [await graph.evaluate(el => getComputedStyle(el).color)]
    for (const [kind, value] of [['keyword', 'GRAPH'], ['string', "'app'"], ['number', '12']]) {
      const span = graph.locator('[data-code-token=' + kind + ']').filter({ hasText: new RegExp('^' + value + '$') }).first()
      colors.push(await span.evaluate(el => getComputedStyle(el).color))
    }
    assert.equal(new Set(colors).size, 4)
    await page.goto(url + 'guide/embedded/')
    const rust = page.locator('article [data-language=rust] code')
    assert.ok((await rust.locator('[data-code-token=keyword]').allTextContents()).includes('let'))
    assert.ok((await rust.locator('[data-code-token=string]').allTextContents()).includes('"memory://"'))
    await page.goto(url + 'reference/')
    assert.ok(await sql.filter({ hasText: 'total >= 20000' }).count())
    await page.goto(url + 'guide/postgresql/')
    assert.ok(await page.locator('[data-code-block] code').filter({ hasText: 'Scan(&value)' }).count())
    await page.goto(url + 'types/geo/')
    assert.ok(await page.locator('article .reader-examples > [data-code-block][data-language=sql] code [data-code-token=keyword]').count() > 0)
    assert.ok(await page.locator('figure[data-example] code [data-code-token=keyword]').count() > 0)
  } finally { await page.close() }
})

test('Tables SQL distinguishes every token kind from plain text in both schemes', async () => {
  const page = await browser.newPage({ javaScriptEnabled: false })
  try {
    await page.goto(url + collectionRoot + 'tables/')
    const code = page.locator('article [data-code-block][data-language=sql] code').filter({ hasText: 'CREATE TABLE services' })
    assert.deepEqual(await code.locator('[data-code-token=type]').allTextContents(), ['TEXT', 'IPADDR', 'PORT', 'IPADDR'])
    for (const scheme of ['light', 'dark']) {
      const colors = await code.evaluate((block, scheme) => {
        document.body.dataset.colorScheme = scheme
        const kinds = ['text', 'keyword', 'type', 'string', 'number', 'comment']
        return kinds.map(kind => getComputedStyle(block.querySelector('[data-code-token=' + kind + ']')).color)
      }, scheme)
      assert.equal(new Set(colors).size, colors.length, scheme + ' ' + colors.join(', '))
    }
  } finally { await page.close() }
})

test('editing a route keeps the displayed SQL highlighted', async () => {
  const page = await browser.newPage()
  try {
    await page.goto(url + 'lab/route-selection/')
    await page.getByRole('combobox', { name: 'Algorithm', exact: true }).selectOption('dijkstra')
    const code = page.locator('[data-route-lab] pre code')
    assert.match(await code.textContent(), /'dijkstra'/)
    assert.ok((await code.locator('[data-code-token=string]').allTextContents()).includes("'dijkstra'"))
    const select = code.locator('[data-code-token=keyword]').filter({ hasText: /^SELECT$/ })
    assert.notEqual(await select.first().evaluate(el => getComputedStyle(el).color), await code.evaluate(el => getComputedStyle(el).color))
  } finally { await page.close() }
})

test('the navbar centers desktop search and keeps the explorer and console on reader pages only', async () => {
  const page = await browser.newPage({ viewport: { width: 1280, height: 800 }, reducedMotion: 'reduce' })
  try {
    await page.goto(url)
    const header = page.getByRole('banner')
    const search = header.getByRole('button', { name: 'Search docs', exact: true })
    await search.waitFor()
    const box = await search.boundingBox()
    assert.ok(Math.abs(box.x + box.width / 2 - 640) < 2)
    for (const width of [1280, 540, 320]) {
      await page.setViewportSize({ width, height: 800 })
      let homeHeader, homeSearch
      for (const path of ['', 'guide/getting-started/']) {
        await page.goto(url + path)
        await search.waitFor()
        const bar = await header.boundingBox()
        const trigger = await search.boundingBox()
        assert.ok(await header.evaluate(el => el.scrollWidth <= el.clientWidth), String(width))
        await header.getByRole('button', { name: 'Quick preferences' }).waitFor()
        assert.equal(await header.locator('[data-explore]').count(), path ? 1 : 0)
        assert.equal(await page.locator('#docs-tools').count(), path ? 1 : 0)
        if (!path) {
          assert.equal(await page.getByRole('button', { name: /Developer Console/i }).count(), 0)
          assert.equal(await page.locator('.workspace').evaluate(el => getComputedStyle(el).paddingBottom), '0px')
        }
        assert.ok(Math.abs(trigger.y + trigger.height / 2 - bar.y - bar.height / 2) <= 1)
        if (path) {
          assert.equal(bar.height, homeHeader)
          assert.equal(trigger.height, homeSearch)
        } else {
          homeHeader = bar.height
          homeSearch = trigger.height
        }
      }
    }
    const actions = [search, header.getByRole('button', { name: 'Quick preferences' }), header.getByRole('link', { name: /GitHub/ }), header.getByRole('link', { name: 'Sign up' }), header.getByRole('button', { name: 'Explore data' })]
    let right = 0
    for (const action of actions) {
      const box = await action.boundingBox()
      assert.ok(box && box.x >= right - 1 && box.x + box.width <= 320)
      right = box.x + box.width
    }
    assert.equal(await actions[3].getAttribute('href'), 'https://app.reddb.io/register?source=docs')
  } finally { await page.close() }
})

test('Getting started leads from the hero to the browser example and local setup', async () => {
  const page = await browser.newPage({ viewport: { width: 1366, height: 800 } })
  try {
    await page.goto(url)
    const hero = page.locator('.landing-hero')
    assert.equal(await hero.locator('[data-hero-cta]').count(), 2)
    assert.equal(await hero.getByRole('link', { name: 'Get a free database' }).getAttribute('href'), 'https://app.reddb.io/register?source=docs')
    assert.ok(await hero.locator('img').evaluate(img => img.complete && img.naturalWidth > 0))
    assert.deepEqual(await page.locator('.landing-inner > section h2').allTextContents(), ['What is RedDB?', 'Explore the docs'])
    await hero.getByRole('link', { name: /Get started/i }).click()
    await page.getByRole('heading', { name: 'Getting started', level: 1 }).waitFor()
    const sidebar = page.locator('#sidebar')
    const guide = sidebar.getByRole('list', { name: 'Introduction', exact: true })
    const toggle = page.locator('.article-toc summary')
    await toggle.click()
    const topics = page.getByRole('navigation', { name: 'On this page' })
    await guide.getByRole('link', { name: 'Getting started' }).waitFor()
    assert.deepEqual(await guide.getByRole('link').allInnerTexts(), ['Getting started'])
    assert.equal(await guide.locator('[aria-current="page"]').innerText(), 'Getting started')
    const headings = await page.locator('article h2[id]').evaluateAll(nodes => nodes.map(h => [h.id, h.textContent]))
    assert.equal(headings[0][0], 'collections')
    assert.equal(await sidebar.getByRole('link').count(), 1)
    assert.equal(await topics.getByRole('link').count(), headings.length)
    for (const [id, label] of headings) {
      await topics.getByRole('link', { name: label, exact: true }).click()
      assert.equal(await page.locator('article :target').getAttribute('id'), id)
    }
    await topics.getByRole('link', { name: 'Run SQL in your browser' }).click()
    await toggle.click()
    await page.locator('article [data-example=first] [data-run]').click()
    await page.locator('[data-table-explorer] tbody tr').first().waitFor()
    assert.deepEqual(await cells(page), ['LIS'])
    await closeExplorer(page)
    const rail = page.locator('div.rail [data-sidebar-rail]')
    await rail.getByRole('link', { name: 'Drivers' }).click()
    const drivers = sidebar.getByRole('list', { name: 'Drivers', exact: true })
    await drivers.getByRole('link', { name: 'PostgreSQL connections' }).click()
    assert.equal(await drivers.locator('[aria-current="page"]').innerText(), 'PostgreSQL connections')
    await rail.getByRole('link', { name: 'Introduction' }).click()
    await page.waitForLoadState('load')
    await page.setViewportSize({ width: 375, height: 780 })
    await toggle.click()
    await topics.getByRole('link', { name: 'Install the CLI' }).click()
    assert.equal(new URL(page.url()).hash, '#install')
    assert.equal(await sidebar.isVisible(), false)
  } finally { await page.close() }
})

test('the consent banner gates Google measurement and reopens from Cookie settings', async () => {
  const page = await browser.newPage({ viewport: { width: 375, height: 780 }, serviceWorkers: 'block' })
  try {
    const production = 'https://docs.reddb.io/'
    let tags = 0
    await page.route(production + '**', async route => {
      const preview = new URL(route.request().url().slice(production.length), url)
      await route.fulfill({ response: await page.request.get(preview.href) })
    })
    await page.route('https://www.googletagmanager.com/**', route => { tags++; return route.fulfill({ body: '' }) })
    await page.goto(production + 'guide/getting-started/')
    const banner = page.getByRole('region', { name: 'Cookies' })
    await banner.waitFor()
    const bounds = await banner.boundingBox()
    assert.ok(bounds.width >= 300 && bounds.x >= 0 && bounds.x + bounds.width <= 375)
    assert.equal(tags, 0)
    await banner.getByRole('button', { name: 'Essential only' }).click()
    await page.reload()
    await page.getByRole('button', { name: 'Cookie settings' }).click()
    assert.equal(tags, 0)
    await banner.getByRole('button', { name: 'Accept all' }).click()
    await page.waitForFunction(() => window.dataLayer.some(item => item.event === 'gtm.js'))
    await page.reload()
    await page.getByRole('button', { name: 'Cookie settings' }).waitFor()
    assert.equal(await banner.count(), 0)
    assert.equal(await page.getByRole('checkbox', { name: 'Allow usage analytics' }).count(), 0)
    assert.equal(tags, 2, 'Accept once and restore the grant on reload')
    const cookie = (await page.context().cookies(production)).find(entry => entry.name === '__rdb_consent')
    assert.ok(cookie.secure)
    const saved = JSON.parse(decodeURIComponent(cookie.value))
    assert.equal(saved.analytics_storage, 'granted')
    for (const key of ['ad_storage', 'ad_user_data', 'ad_personalization']) assert.equal(saved[key], 'denied')
    const signupClicks = () => page.evaluate(() => {
      const link = document.querySelector('[data-signup]')
      link.addEventListener('click', event => event.preventDefault(), { once: true })
      link.click()
      return window.dataLayer.filter(entry => entry[1] === 'docs_signup_click').length
    })
    assert.equal(await signupClicks(), 1)
    await page.getByRole('button', { name: 'Cookie settings' }).click()
    await Promise.all([page.waitForNavigation(), banner.getByRole('button', { name: 'Essential only' }).click()])
    await page.getByRole('button', { name: 'Cookie settings' }).waitFor()
    assert.equal(tags, 2)
    assert.equal(await signupClicks(), 0)
    await page.context().clearCookies()
    await page.addInitScript(() => Object.defineProperty(navigator, 'globalPrivacyControl', { value: true }))
    await page.reload()
    assert.ok(await banner.getByRole('button', { name: 'Accept all' }).isDisabled())
    assert.equal(tags, 2)
  } finally { await page.close() }
})

test('the reCAPTCHA badge moves to an inline disclosure when a widget is present', async () => {
  const page = await browser.newPage({ viewport: { width: 320, height: 640 } })
  try {
    for (const path of ['', 'guide/collection-models/']) {
      await page.goto(url + path)
      const notice = page.locator('footer .recaptcha-disclosure')
      assert.equal(await notice.count(), 1)
      assert.equal(await notice.isVisible(), false)
      await page.evaluate(() => {
        const badge = document.createElement('div')
        badge.className = 'grecaptcha-badge'
        document.body.append(badge)
      })
      assert.equal(await page.locator('.grecaptcha-badge').evaluate(el => getComputedStyle(el).visibility), 'hidden')
      assert.ok(await notice.isVisible())
      assert.equal(await notice.getByRole('link', { name: 'Privacy Policy' }).getAttribute('href'), 'https://policies.google.com/privacy')
      assert.equal(await notice.getByRole('link', { name: 'Terms of Service' }).getAttribute('href'), 'https://policies.google.com/terms')
      await page.locator('.grecaptcha-badge').evaluate(el => el.remove())
      assert.equal(await notice.isVisible(), false)
    }
  } finally { await page.close() }
})

test('landing links enter the reader without requiring JavaScript', async () => {
  const page = await browser.newPage({ javaScriptEnabled: false, viewport: { width: 1440, height: 900 } })
  await page.goto(url)
  assert.equal(await page.locator('link[rel=canonical]').getAttribute('href'), 'https://docs.reddb.io/')
  assert.equal(await page.locator('script[src$="docs-reader.js"]').count(), 0)
  assert.equal(await page.locator('.landing-inner > section[data-theme=article] h2[data-heading]').count(), 2)
  assert.equal(await page.locator('.landing-intro [data-prose] p[data-lead]').count(), 1)
  assert.equal(await page.locator('[data-grid-list] a [data-card]').count(), 8)
  const links = page.locator('main a[href^="./"]:visible')
  const paths = await links.evaluateAll(nodes => nodes.map(node => node.getAttribute('href')))
  assert.deepEqual([...new Set(paths)], ['./guide/getting-started/', './guide/collection-models/', './types/', './reference/', './engine/', './guide/drivers/', './deployment/', './lab/'])
  for (let i = 0; i < paths.length; i++) {
    await links.nth(i).click()
    await page.waitForURL(new URL(paths[i], url).href)
    assert.ok(await page.locator('.rail').isVisible())
    assert.equal(await page.locator('#sidebar').count(), 1)
    await page.getByRole('link', { name: 'RedDB documentation home' }).click()
    await page.waitForURL(url)
    assert.equal(await page.locator('.rail, #sidebar, [data-menu]').count(), 0)
  }
  await page.close()
})

test('previous Guide bookmarks retain their query and heading under the section prefix', async () => {
  const page = await browser.newPage()
  try {
    for (const [oldPath, newPath] of [
      ['guide/', 'guide/getting-started/'], ['getting-started/', 'guide/getting-started/'],
      ...['collection-models', 'drivers', 'postgresql', 'embedded', 'nano-esp32', 'server', 'cluster', 'serverless']
        .map(slug => ['getting-started/' + slug + '/', 'guide/' + slug + '/']),
    ]) {
      await page.goto(url + oldPath + '?source=bookmark#content')
      await page.waitForURL(url + newPath + '?source=bookmark#content')
      assert.equal(await page.locator('main:target').count(), 1)
    }
  } finally { await page.close() }
})

test('the local REST lab routes fetch to the SQL file, including on offline reload', { timeout: 180000 }, async () => {
  const page = await browser.newPage()
  try {
    const downloads = []
    page.on('request', request => {
      if (/flight-sample\.rdb|flight-directory-/.test(request.url())) downloads.push(request.url())
    })
    const syntax = []
    page.on('request', request => {
      if (request.url().includes('/assets/syntax/')) syntax.push(request.url().split('/').pop())
    })
    await page.goto(url + 'lab/rest/')
    const publish = page.getByRole('button', { name: 'Publish locally' })
    const response = page.locator('[data-rest-response]')
    await publish.click()
    await response.filter({ hasText: /200 GET/ }).waitFor({ timeout: 120000 })
    assert.match(await response.innerText(), /\[\]/)
    const request = page.getByRole('button', { name: 'JavaScript request' })
    assert.equal(await request.getAttribute('aria-expanded'), 'true')
    await request.click()
    assert.equal(await request.getAttribute('aria-expanded'), 'false')
    await request.click()
    const snippet = page.locator('[data-callout] pre code').filter({ hasText: 'fetch(' })
    await snippet.locator('[data-code-token=string]').first().waitFor()
    assert.equal(syntax.filter(file => file.startsWith('javascript-')).length, 1)
    assert.ok(syntax.every(file => /^(javascript|code-engine-grammar)-/.test(file)), syntax.join(', '))
    assert.deepEqual(downloads, [])
    const call = (method, path, body) => page.evaluate(async ({ method, path, body }) => {
      const reply = await fetch('/rest/v1/' + path, { method, body, headers: { 'Content-Type': 'application/json' } })
      return { status: reply.status, text: await reply.text() }
    }, { method, path, body })
    assert.equal((await call('GET', 'private')).status, 404)
    assert.equal((await call('POST', 'notes', '{')).status, 400)
    assert.equal((await call('POST', 'notes', 'x'.repeat(8193))).status, 413)
    assert.equal((await call('POST', 'notes', '{"id":1,"body":"Hello","other":2}')).status, 422)
    await page.getByText('POST', { exact: true }).first().click()
    await page.getByRole('button', { name: 'Send POST' }).click()
    await response.filter({ hasText: /201 POST/ }).waitFor()
    await page.getByRole('button', { name: 'Run example' }).click()
    await finished(page)
    assert.deepEqual(await cells(page), ['1', 'Hello'])
    await closeExplorer(page)
    await page.context().setOffline(true)
    await page.reload()
    assert.equal((await call('GET', 'notes')).status, 404)
    await publish.click()
    await response.filter({ hasText: 'Hello' }).waitFor()
    await snippet.locator('[data-code-token=string]').first().waitFor()
    assert.equal((await call('PATCH', 'notes/1', '{"id":2}')).status, 422)
    assert.ok([200, 204].includes((await call('PATCH', 'notes/1', '{"body":"offline"}')).status))
    assert.deepEqual(JSON.parse((await call('GET', 'notes?body=eq.offline')).text), [{ id: 1, body: 'offline' }])
    assert.equal((await call('DELETE', 'notes/1')).status, 204)
    assert.equal((await call('GET', 'notes/1')).status, 404)
    await page.getByRole('button', { name: 'Unpublish' }).click()
    assert.equal((await call('GET', 'notes')).status, 404)
  } finally { await page.close() }
})

test('public controls use Expressive, tools use Tactile and both honor reduced motion', async () => {
  const page = await browser.newPage({ reducedMotion: 'no-preference' })
  try {
    const motion = locator => locator.evaluate(element => {
      const style = getComputedStyle(element)
      return ['press-scale', 'hover-lift', 'slide-duration'].map(name =>
        parseFloat(style.getPropertyValue('--reddb-motion-' + name)))
    })
    const search = page.getByRole('button', { name: 'Search docs', exact: true })
    await page.goto(url)
    assert.equal(await page.locator('body').getAttribute('data-motion'), 'expressive')
    const expressive = await motion(search)
    assert.ok(expressive[0] < 1 && expressive[1] < 0 && expressive[2] > 0)
    const y = (await search.boundingBox()).y
    await search.hover()
    await search.evaluate(el => Promise.all(el.getAnimations().map(animation => animation.finished)))
    assert.ok((await search.boundingBox()).y < y)
    await page.goto(url + 'guide/collection-models/')
    const rail = page.locator('div.rail [data-sidebar-rail]')
    const tools = page.locator('#docs-tools [data-motion=tactile]')
    assert.deepEqual(await motion(rail), expressive)
    assert.deepEqual(await motion(search), expressive)
    const tactile = await motion(tools)
    assert.ok(tactile[0] > expressive[0] && tactile[0] < 1)
    await page.emulateMedia({ reducedMotion: 'reduce' })
    for (const control of [search, rail, tools]) assert.deepEqual(await motion(control), [1, 0, 0])
  } finally { await page.close() }
})

test('documentation preferences survive links and reloads and keep the landing title readable', async () => {
  const page = await browser.newPage({ colorScheme: 'light' })
  try {
    const trigger = page.getByRole('button', { name: 'Quick preferences' })
    const popup = page.getByRole('dialog', { name: 'Quick preferences' })
    const choose = name => popup.getByText(name, { exact: true }).click()
    const appearance = () => page.locator('body').evaluate(({ dataset }) => [dataset.colorScheme, dataset.density])
    const titleColor = () => page.locator('.landing-hero h1').evaluate(el => getComputedStyle(el).color)
    await page.goto(url)
    await trigger.click()
    const light = await titleColor()
    await choose('Dark')
    await choose('Compact')
    await page.keyboard.press('Escape')
    assert.deepEqual(await appearance(), ['dark', 'compact'])
    const dark = await titleColor()
    const start = page.locator('.landing-hero').getByRole('link', { name: /Get started/ })
    const labelColor = () => start.evaluate(el => getComputedStyle(el).color)
    const idle = await labelColor()
    await start.hover()
    await start.evaluate(el => Promise.all(el.getAnimations().map(animation => animation.finished)))
    assert.equal(await labelColor(), idle)
    await start.click()
    await page.locator('div.rail [data-sidebar-rail]').waitFor()
    assert.deepEqual(await appearance(), ['dark', 'compact'])
    assert.equal(await page.locator('.rail').evaluate(el => el.shadowRoot.firstElementChild.dataset.density), 'compact')
    await page.locator('.brand').click()
    await trigger.waitFor()
    assert.deepEqual(await appearance(), ['dark', 'compact'])
    assert.notEqual(dark, light)
    assert.equal(await titleColor(), await page.locator('body').evaluate(el => getComputedStyle(el).color))
    await trigger.click()
    await choose('System')
    await page.reload()
    await trigger.waitFor()
    assert.deepEqual(await appearance(), ['light', 'compact'])
    await page.emulateMedia({ colorScheme: 'dark' })
    await page.locator('body[data-color-scheme="dark"]').waitFor()
    assert.equal(await titleColor(), dark)
  } finally { await page.close() }
})

test('keyboard users can skip navigation and follow the section trail before JavaScript loads', async () => {
  const page = await browser.newPage({ javaScriptEnabled: false })
  try {
    await page.goto(url + 'types/network/')
    await page.keyboard.press('Tab')
    assert.equal(await page.locator('[data-skip-link]:focus').count(), 1)
    assert.equal(await page.locator('[data-explore]').isVisible(), false)
    await page.keyboard.press('Enter')
    await page.waitForURL(url + 'types/network/#content')
    assert.equal(await page.locator('main:focus').count(), 1)
    const trail = page.getByRole('navigation', { name: 'Breadcrumbs' })
    await trail.getByRole('link', { name: 'Types' }).click()
    await page.waitForURL(url + 'types/')
    await trail.getByRole('link', { name: 'Docs' }).click()
    await page.waitForURL(url)
  } finally { await page.close() }
})

test('native sidebar groups the current page and the links within a guide', async () => {
  const page = await browser.newPage()
  try {
    await page.goto(url + 'guide/collection-models/')
    const menu = page.locator('#sidebar [data-sidebar-navigation]')
    await menu.waitFor()
    const lists = menu.getByRole('list')
    assert.deepEqual(await lists.evaluateAll(nodes => nodes.map(node => node.getAttribute('aria-label'))),
      ['Collections', 'Choose a model', 'Guides', 'Reference', 'Examples'])
    assert.equal(await menu.locator('[aria-current="page"]').count(), 1)
    assert.equal(await menu.locator('h3').count(), 0)
    const models = menu.getByRole('list', { name: 'Choose a model' })
    assert.deepEqual(await models.locator('a').allInnerTexts(),
      ['Tables', 'Documents', 'Key–value', 'Time series', 'Streams', 'Queues', 'Graphs', 'Vectors'])
    await models.getByRole('link', { name: 'Graphs' }).click()
    await page.waitForURL(url + collectionRoot + 'graphs/')
    await menu.waitFor()
    assert.equal(await menu.locator('[aria-current="page"]').innerText(), 'Graphs')
    assert.equal(await menu.getByRole('list', { name: 'Reference' }).getByText('Inspect the catalog').count(), 1)
    await menu.getByRole('list', { name: 'Examples' }).getByText('Airport examples').click()
    await page.waitForURL(url + collectionRoot + 'airports/')
    await menu.waitFor()
    assert.equal(await menu.locator('[aria-current="page"]').innerText(), 'Airport examples')
    await page.goto(url + 'types/network/')
    await menu.waitFor()
    assert.equal(await lists.count(), 5)
    const domain = menu.getByRole('list', { name: 'Domain types' })
    assert.equal(await domain.locator('[aria-current="page"]').innerText(), 'Network Types')
    await menu.getByRole('list', { name: 'Values and units' }).getByRole('link', { name: 'Temporal Types' }).click()
    await page.waitForURL(url + 'types/temporal/')
    await menu.waitFor()
    assert.equal(await menu.locator('[aria-current="page"]').innerText(), 'Temporal Types')
  } finally { await page.close() }
})

test('Article sets the Engine reading scale and measure in both color schemes', async () => {
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } })
  try {
    await page.goto(url + 'engine/')
    const preferences = page.getByRole('button', { name: 'Quick preferences' })
    await preferences.waitFor()
    for (const scheme of ['Light', 'Dark']) {
      await preferences.click()
      await page.getByRole('dialog', { name: 'Quick preferences' }).getByText(scheme, { exact: true }).click()
      await page.keyboard.press('Escape')
      assert.equal(await page.locator('body').getAttribute('data-color-scheme'), scheme.toLowerCase())
      const metrics = await page.locator('article[data-theme="article"]').evaluate(async article => {
        await document.fonts.ready
        const type = selector => {
          const style = getComputedStyle(article.querySelector('.reader-prose ' + selector))
          return [parseFloat(style.fontSize), Math.round(parseFloat(style.lineHeight))]
        }
        const prose = article.querySelector('.reader-prose')
        const style = getComputedStyle(prose)
        return {
          title: type('h1'), lead: type('[data-lead]'), heading: type('h2'), subheading: type('h3'),
          body: type('p:not([data-lead])'), code: type('p code')[0],
          measure: style.getPropertyValue('--reddb-theme-measure').trim(),
          fullWidth: Math.abs(prose.getBoundingClientRect().width - parseFloat(style.maxWidth)) < 1,
        }
      })
      assert.deepEqual(metrics, {
        title: [30, 38], lead: [18, 27], heading: [20, 25], subheading: [18, 23],
        body: [16, 26], code: 14, measure: '68ch', fullWidth: true,
      }, scheme)
    }
  } finally { await page.close() }
})

test('reader uses the native panel disclosure, resize keys and quick preferences', async () => {
  const page = await browser.newPage({ viewport: { width: 1280, height: 800 } })
  try {
    await page.goto(url + 'guide/getting-started/')
    const toggle = page.locator('[data-sidebar-toggle]')
    await toggle.waitFor()
    const trail = page.getByRole('navigation', { name: 'Breadcrumbs' })
    assert.equal(await trail.locator('[aria-current="page"]').innerText(), 'Introduction')
    assert.equal(await trail.getByRole('button').count(), 0)
    const panel = page.locator('#sidebar.native-panel [data-sidebar-dock]')
    const rail = page.locator('div.rail [data-sidebar-rail]')
    assert.equal(await page.locator('article').getAttribute('data-theme'), 'article')
    assert.equal(await page.locator('.reader-prose').first().getAttribute('data-prose-measure'), 'prose')
    await page.evaluate(() => document.fonts.ready)
    const initialRail = await rail.boundingBox()
    const initial = await panel.boundingBox()
    await panel.getByRole('separator').press('ArrowRight')
    const resized = await panel.boundingBox()
    assert.ok(resized.width > initial.width)
    await toggle.press('Enter')
    assert.equal(await toggle.getAttribute('aria-expanded'), 'false')
    await toggle.press('Space')
    assert.equal((await panel.boundingBox()).width, resized.width)
    const trigger = page.getByRole('button', { name: 'Quick preferences' })
    await trigger.click()
    const popup = page.getByRole('dialog', { name: 'Quick preferences' })
    for (const name of ['Tiny', 'Compact', 'Spacious', 'Comfortable']) {
      await popup.getByText(name, { exact: true }).click()
      assert.equal(await page.locator('body').getAttribute('data-density'), name.toLowerCase())
      if (name === 'Compact' || name === 'Comfortable') {
        const labels = rail.locator('[data-sidebar-rail-label]:visible')
        const names = name === 'Compact'
          ? ['Intro', 'Models', 'Types', 'Queries', 'Engine', 'Drivers', 'Deploy', 'Lab']
          : ['Introduction', 'Collections', 'Types', 'Queries', 'Engine', 'Drivers', 'Deployment', 'Lab']
        assert.deepEqual(await labels.allTextContents(), names)
        const broken = await labels.evaluateAll(nodes => nodes.filter(el =>
          el.scrollWidth > el.clientWidth || el.clientHeight > parseFloat(getComputedStyle(el).lineHeight) + 1
        ).map(el => el.textContent))
        assert.deepEqual(broken, [], name)
      }
      if (name === 'Compact') assert.ok((await rail.boundingBox()).width < initialRail.width)
      if (name === 'Comfortable') assert.equal((await rail.boundingBox()).width, initialRail.width)
    }
    await popup.getByText('Dark', { exact: true }).click()
    assert.equal(await page.locator('body').getAttribute('data-color-scheme'), 'dark')
    await page.emulateMedia({ colorScheme: 'light' })
    await popup.getByText('System', { exact: true }).click()
    assert.equal(await page.locator('body').getAttribute('data-color-scheme'), 'light')
    await page.keyboard.press('Escape')
    await popup.waitFor({ state: 'hidden' })
  } finally { await page.close() }
})

test('the native rail fills its reader column down to the console and scrolls on short screens', async () => {
  const page = await browser.newPage({ viewport: { width: 1280, height: 900 } })
  try {
    await page.goto(url + 'guide/collection-models/')
    const rail = page.locator('div.rail [data-sidebar-rail]')
    await rail.waitFor()
    const header = await page.locator('.topbar').boundingBox()
    for (const height of [900, 360]) {
      await page.setViewportSize({ width: 1280, height })
      // The kit switches to icons in a ResizeObserver after the viewport changes.
      await page.locator('div.rail [data-sidebar-rail-labels]').waitFor({ state: height === 360 ? 'detached' : 'attached' })
      const host = await page.locator('.rail').boundingBox()
      const nav = await rail.boundingBox()
      assert.deepEqual(nav, host, 'The visible rail and the space reserved for it must match')
      assert.equal(nav.y, header.y + header.height)
      const panel = await page.locator('[data-developer-panel]').boundingBox()
      assert.ok(Math.abs(nav.y + nav.height - panel.y) <= 1)
      assert.equal((await page.locator('#sidebar').boundingBox()).x, nav.x + nav.width)
    }
    await rail.getByRole('link', { name: 'Introduction' }).press('End')
    const last = await rail.getByRole('link', { name: 'Lab' }).boundingBox()
    const nav = await rail.boundingBox()
    assert.ok(last.y >= nav.y && last.y + last.height <= nav.y + nav.height)
    await page.getByRole('button', { name: 'Hide contents' }).click()
    assert.equal((await page.locator('main').boundingBox()).x, nav.x + nav.width)
    await page.locator('#practice').scrollIntoViewIfNeeded()
    assert.deepEqual(await rail.boundingBox(), nav)
  } finally { await page.close() }
})

test('closing contents gives its column to the article on guide and reference pages', async () => {
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } })
  try {
    for (const path of ['guide/drivers/', 'types/geo/']) {
      await page.goto(url + path)
      const article = page.locator('article')
      const open = await article.boundingBox()
      const column = await page.locator('#sidebar').boundingBox()
      await page.getByRole('button', { name: 'Hide contents' }).click()
      const closed = await article.boundingBox()
      const rail = await page.locator('.rail').boundingBox()
      assert.equal((await page.locator('main').boundingBox()).x, rail.x + rail.width, path)
      assert.ok(closed.width >= open.width + column.width - 1, path)
      await page.getByRole('button', { name: 'Show Contents' }).click()
      assert.equal((await article.boundingBox()).width, open.width, path)
    }
  } finally { await page.close() }
})

test('the rail and dock can reopen contents on the current page or in another section', async () => {
  for (const width of [1280, 375]) {
    const page = await browser.newPage({ viewport: { width, height: 800 } })
    try {
      const path = url + 'guide/drivers/#coverage'
      await page.goto(path)
      const menu = page.locator('#sidebar')
      const rail = page.getByRole('navigation', { name: 'Documentation sections' })
      const toggle = width === 375 ? rail.getByRole('button', { name: 'Contents' }) : menu.locator('[data-sidebar-toggle]')
      if (width === 375) await toggle.click()
      await menu.getByRole('button', { name: /^(Close|Hide) Contents$/ }).click()
      if (width === 375) await rail.getByRole('button', { name: 'Contents' }).press('Enter')
      else await rail.getByRole('link', { name: 'Drivers' }).press('Enter')
      assert.equal(page.url(), path)
      assert.equal(await menu.isVisible(), true)
      assert.equal(await toggle.getAttribute('aria-expanded'), 'true')
      await menu.getByRole('button', { name: /^(Close|Hide) Contents$/ }).click()
      if (width === 375) {
        await rail.getByRole('button', { name: 'Contents' }).click()
        await menu.locator('.section-picker').getByRole('link', { name: 'Types' }).click()
      } else await rail.getByRole('link', { name: 'Types' }).click()
      await page.waitForURL(url + 'types/')
      await menu.getByRole('link', { name: 'Geo Types' }).waitFor()
      await menu.getByRole('button', { name: /^(Close|Hide) Contents$/ }).click()
      await page.reload()
      assert.equal(await menu.isVisible(), false)
    } finally { await page.close() }
  }
})

test('the contents of each article stay in the example column while scrolling', async () => {
  const page = await browser.newPage({ viewport: { width: 1440, height: 800 } })
  try {
    for (const path of ['guide/drivers/', 'types/geo/']) {
      await page.goto(url + path)
      const toc = page.locator('.article-toc')
      assert.equal(await page.locator('#sidebar a[href^="#"]').count(), 0)
      await toc.locator('summary').press('Enter')
      const example = page.locator('.reader-examples').first()
      const left = await page.locator('.reader-prose').first().boundingBox()
      assert.ok((await toc.boundingBox()).x >= left.x + left.width)
      if (await example.count()) assert.ok(Math.abs((await toc.boundingBox()).x - (await example.boundingBox()).x) <= 1)
      await page.evaluate(() => window.scrollTo(0, 500))
      const box = await toc.boundingBox(), header = await page.locator('.topbar').boundingBox()
      assert.ok(box.y >= header.height && box.y < header.height + 16)
      await toc.locator('summary').press('Enter')
      assert.ok((await toc.boundingBox()).height < box.height)
    }
  } finally { await page.close() }
})

test('the reader keeps graph SQL beside its contract and returns it to reading order on mobile', async () => {
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } })
  try {
    await page.goto(url + 'guide/collection-models/graphs/')
    const rail = page.locator('div.rail [data-sidebar-rail]')
    const sections = ['Introduction', 'Collections', 'Types', 'Queries', 'Engine', 'Drivers', 'Deployment', 'Lab']
    assert.deepEqual(await rail.locator('[data-sidebar-rail-label]').allTextContents(), sections)
    assert.equal(await rail.locator('[data-sidebar-rail-item] svg').count(), sections.length)
    const pair = page.locator('.reader-pair').filter({ has: page.locator('#relationships') })
    const sizes = await page.locator('article').evaluate(article =>
      ['h1', 'h2', 'h3'].map(tag => parseFloat(getComputedStyle(article.querySelector(tag)).fontSize)))
    assert.ok(sizes[0] > sizes[1] && sizes[1] > sizes[2], sizes.join(', '))
    const prose = pair.locator('.reader-prose'), example = pair.locator('.reader-examples')
    assert.match(await example.textContent(), /CREATE GRAPH routes/)
    const left = await prose.boundingBox(), right = await example.boundingBox()
    assert.ok(right.x >= left.x + left.width && right.y < left.y + left.height)
    await page.getByRole('button', { name: 'Explore data' }).click()
    const drawer = page.getByRole('dialog', { name: 'Data explorer' })
    await drawer.waitFor()
    assert.equal(await example.isVisible(), false)
    assert.equal(await prose.locator('[data-callout]').isVisible(), true)
    await drawer.evaluate(el => Promise.all(el.getAnimations().map(animation => animation.finished)))
    assert.ok(Math.abs((await drawer.boundingBox()).x - right.x) < 2)
    await closeExplorer(page)
    assert.equal(await example.isVisible(), true)
    await page.setViewportSize({ width: 375, height: 780 })
    const narrow = await prose.boundingBox(), inline = await example.boundingBox()
    assert.ok(inline.y >= narrow.y + narrow.height - 1)
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth))
    await page.locator('[data-bottom-navigation]').getByRole('button', { name: 'Contents' }).click()
    assert.deepEqual(await page.locator('.section-picker a').evaluateAll(links => links.map(link => link.textContent.trim())), sections)
  } finally { await page.close() }
})

test('reader controls, editable results, recovery and independent tabs', async () => {
  const context = await browser.newContext({ viewport: { width: 1366, height: 800 } })
  const page = await context.newPage()
  const wasm = []
  page.on('request', req => { if (req.url().includes('.wasm')) wasm.push(req.url()) })
  await page.goto(url + 'algorithms/')
  const menu = page.locator('[data-sidebar-toggle]')
  await menu.click()
  assert.equal(await page.locator('#sidebar').isVisible(), false)
  await page.reload()
  assert.equal(await menu.getAttribute('aria-expanded'), 'false')
  assert.equal(wasm.length, 0)
  const example = page.locator('[data-example=bfs] [data-run]')
  await example.click()
  await finished(page)
  assert.ok(wasm.length)
  await page.getByLabel('To', { exact: true }).fill('MAD')
  await page.getByRole('button', { name: 'Find path' }).click()
  await finished(page)
  assert.deepEqual(await cells(page), ['LIS → MAD', '1'])
  await page.getByRole('button', { name: 'Graph view', exact: true }).click()
  await page.getByRole('button', { name: 'Maximize explorer' }).click()
  const explorer = page.getByRole('dialog', { name: 'Data explorer' })
  assert.equal(Math.round((await explorer.boundingBox()).width), 1366)
  await page.getByRole('button', { name: 'Restore size' }).click()
  await page.getByRole('button', { name: 'Edit SQL', exact: true }).click()
  await page.getByRole('button', { name: 'Switch to SQL' }).click()
  await page.getByLabel('SQL editor').fill('SELECT id FROM missing_collection')
  await page.keyboard.press('Control+Enter')
  await explorer.getByRole('alert').waitFor()
  await closeExplorer(page)
  await page.getByLabel('SQL editor').fill('SELECT 6 * 7 AS edited')
  await page.keyboard.press('Control+Enter')
  await finished(page)
  assert.deepEqual(await cells(page), ['42'])
  await closeExplorer(page)
  await page.goto(url + 'types/')
  await page.getByRole('button', { name: /Developer Console/ }).click()
  assert.ok((await page.locator('[data-developer-panel]').innerText()).includes('4 queries this session'))
  const list = page.getByRole('region', { name: 'Request list', exact: true })
  await page.getByRole('combobox', { name: /Status/ }).selectOption('Error')
  assert.equal(await list.getByRole('button').count(), 1)
  assert.match(await list.innerText(), /FROM missing_collection/)
  await page.getByRole('tab', { name: 'Timing', exact: true }).click()
  await page.getByRole('table', { name: 'Measured phases' }).waitFor()
  assert.equal(await page.getByRole('tab', { name: 'Waterfall' }).count(), 0)
  await page.getByRole('combobox', { name: /Status/ }).selectOption('all')
  await page.getByRole('tab', { name: 'Queries' }).click()
  await page.getByRole('searchbox', { name: 'Filter requests' }).fill('6 * 7')
  assert.equal(await list.getByRole('button').count(), 1)
  await page.getByRole('button', { name: 'Edit query' }).click()
  assert.equal(await page.getByLabel('SQL editor').inputValue(), 'SELECT 6 * 7 AS edited')
  const tokenColor = kind => page.locator('.tools-form [data-token-kind=' + kind + ']').first().evaluate(el => getComputedStyle(el).color)
  assert.notEqual(await tokenColor('keyword'), await tokenColor('text'))

  const other = await context.newPage()
  await other.goto(url + 'guide/collection-models/airports/')
  await other.locator('[data-example=airport] [data-run]').click()
  await finished(other)
  assert.ok((await cells(other)).includes('Lisbon'))
  await context.close()
})

test('the static menu reserves the native rail and panel width before the reader mounts', async () => {
  for (const density of ['comfortable', 'compact', 'tiny', 'spacious']) {
    const page = await browser.newPage({ viewport: { width: 1350, height: 940 } })
    const { promise, resolve: resume } = Promise.withResolvers()
    try {
      await page.addInitScript(value => localStorage.setItem('reddb-docs-density', value), density)
      await page.route('**/browser/docs-reader.js', async route => { await promise; await route.continue() })
      await page.goto(url + 'engine/', { waitUntil: 'commit' })
      await page.locator('nav.rail [data-sidebar-rail-labels]').waitFor()
      await page.locator('#sidebar [data-sidebar-dock]').waitFor()
      const widths = () => page.evaluate(() => ({
        rail: document.querySelector('.rail').getBoundingClientRect().width,
        panel: document.querySelector('#sidebar').getBoundingClientRect().width,
        articleStart: document.querySelector('main').getBoundingClientRect().x,
      }))
      const before = await widths()
      const captions = await page.locator('nav.rail [data-sidebar-rail-label]:visible').allInnerTexts()
      resume()
      await page.locator('div.rail [data-sidebar-rail]').waitFor()
      await page.locator('#sidebar [data-sidebar-toggle]').waitFor()
      await page.waitForLoadState('load')
      const after = await widths()
      assert.deepEqual(await page.locator('div.rail [data-sidebar-rail-label]:visible').allInnerTexts(), captions, density)
      for (const key of Object.keys(before)) {
        assert.ok(before[key] > 0 && Math.abs(before[key] - after[key]) <= 1,
          density + ' ' + key + ': ' + before[key] + ' → ' + after[key])
      }
    } finally { resume(); await page.close() }
  }
})

test('the static bottom dock spans the viewport at every density', async () => {
  for (const density of ['tiny', 'compact', 'comfortable', 'spacious']) {
    const page = await browser.newPage({ viewport: { width: 375, height: 780 } })
    try {
      await page.addInitScript(value => localStorage.setItem('reddb-docs-density', value), density)
      await page.route('**/browser/docs-reader.js', route => route.abort())
      await page.goto(url + 'engine/')
      const dock = await page.locator('nav.rail').boundingBox()
      assert.equal(dock.width, page.viewportSize().width, density)
      assert.equal(Math.round(dock.y + dock.height), page.viewportSize().height, density)
    } finally { await page.close() }
  }
})

test('mobile menu starts closed even before the navigation module loads', async () => {
  const page = await browser.newPage({ viewport: { width: 375, height: 780 } })
  try {
    await page.route('**/workspace.js', route => route.abort())
    await page.goto(url + 'guide/getting-started/')
    await page.locator('#sidebar').waitFor({ state: 'attached' })
    assert.equal(await page.locator('#sidebar').isVisible(), false)
  } finally { await page.close() }
})

test('mobile dock, menu and console support a narrow viewport', async () => {
  const page = await browser.newPage({ viewport: { width: 375, height: 780 } })
  await page.goto(url)
  const rail = page.getByRole('navigation', { name: 'Documentation sections' })
  assert.equal(await rail.count(), 0)
  assert.equal(await page.locator('#sidebar, [data-menu]').count(), 0)
  await page.getByRole('link', { name: 'Get started', exact: false }).click()
  assert.equal(await page.locator('#sidebar').isVisible(), false)
  const dock = page.locator('[data-bottom-navigation]')
  await dock.waitFor()
  const { y, height } = await dock.boundingBox()
  assert.equal(Math.round(y + height), 780)
  await rail.getByRole('button', { name: 'Contents' }).click()
  await page.locator('.section-picker').getByRole('link', { name: 'Types' }).click()
  await page.getByRole('navigation', { name: 'Documentation menu' }).getByRole('link', { name: 'Geo Types' }).click()
  await page.locator('[data-example=coordinates] [data-run]').click()
  await finished(page)
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true)
  await closeExplorer(page)
  assert.equal(await page.getByRole('dialog', { name: 'Data explorer' }).isVisible(), false)
  await page.close()
})

test('mobile reader keeps the console and every dock action in separate touch areas', async () => {
  const page = await browser.newPage({ viewport: { width: 375, height: 740 }, isMobile: true, hasTouch: true })
  try {
    await page.goto(url + 'guide/getting-started/')
    const dock = page.locator('[data-bottom-navigation]')
    const toggle = dock.getByRole('button', { name: 'Console', exact: true })
    const panel = page.locator('[data-developer-panel]')
    await dock.waitFor()
    assert.equal(await toggle.count(), 1, 'The mobile dock must provide the console toggle')
    assert.equal(await panel.isVisible(), false)
    await toggle.tap()
    assert.equal(await panel.evaluate(el => getComputedStyle(el).colorScheme), 'dark')
    assert.notEqual(await dock.evaluate(el => getComputedStyle(el).colorScheme), 'dark')
    async function checkBounds() {
      const bar = await dock.boundingBox(), console = await panel.boundingBox()
      assert.ok(Math.abs(console.y + console.height - bar.y) <= 1, 'Console ends at the dock')
      assert.ok(Math.abs(bar.y + bar.height - page.viewportSize().height) <= 1, 'Dock reaches viewport bottom')
      for (const action of await dock.locator('a,button').all()) await action.tap({ trial: true })
    }
    await checkBounds()
    await panel.getByRole('button', { name: 'Maximize panel' }).tap()
    await checkBounds()
    assert.equal((await panel.boundingBox()).y, 0)
    await page.setViewportSize({ width: 740, height: 375 })
    await checkBounds()
    await panel.getByRole('button', { name: 'Restore panel size' }).tap()
    await panel.getByRole('separator').press('Home')
    await checkBounds()
    await panel.getByRole('button', { name: 'Close', exact: true }).tap()
    assert.equal(await panel.isVisible(), false)
    assert.equal(await toggle.getAttribute('aria-expanded'), 'false')
    await toggle.tap()
    await toggle.tap()
    assert.equal(await panel.isVisible(), false)
    await dock.getByRole('link', { name: 'Queries' }).tap()
    await page.waitForURL(url + 'reference/')
    await page.setViewportSize({ width: 1024, height: 768 })
    await page.getByRole('button', { name: /Developer Console/i }).waitFor()
    assert.equal(await dock.isVisible(), false)
    await page.setViewportSize({ width: 375, height: 740 })
    await page.goto(url)
    await page.getByRole('button', { name: 'Quick preferences' }).waitFor()
    assert.equal(await page.getByRole('button', { name: /Developer Console/i }).count(), 0)
    assert.equal(await dock.count(), 0)
  } finally { await page.close() }
})

test('narrow dock keeps its captions inside each action and switches between contents and console', async () => {
  const page = await browser.newPage({ viewport: { width: 320, height: 640 }, hasTouch: true })
  try {
    await page.goto(url + 'guide/getting-started/')
    const dock = page.locator('[data-bottom-navigation]')
    const actions = dock.locator('[data-nav-item]')
    await dock.waitFor()
    assert.deepEqual(await actions.locator('[data-nav-label]').allTextContents(), ['Contents', 'Introduction', 'Queries', 'Lab', 'Console'])
    assert.equal(await dock.getByRole('link', { name: 'Overview' }).count(), 0)
    const current = dock.locator('[aria-current]')
    assert.equal(await current.textContent().then(label => label.trim()), 'Introduction')
    const bar = await dock.boundingBox()
    for (const action of await actions.all()) {
      const label = await action.locator('[data-nav-label]').boundingBox()
      const box = await action.evaluate(el => el.getBoundingClientRect().toJSON())
      assert.ok(box.width >= 44 && box.height >= 44, 'Every dock action is a touch target')
      assert.ok(Math.abs(box.y + box.height / 2 - bar.y - bar.height / 2) <= 1, 'Dock actions are centered vertically')
      assert.ok(label.x >= box.x - 1 && label.x + label.width <= box.x + box.width + 1, 'Caption fits its action')
    }
    const guide = dock.getByRole('button', { name: 'Contents' })
    const consoleToggle = dock.getByRole('button', { name: 'Console' })
    const menu = page.locator('#sidebar')
    assert.equal(await guide.getAttribute('aria-expanded'), 'false')
    await guide.tap()
    assert.equal(await guide.getAttribute('aria-expanded'), 'true')
    assert.equal(await guide.getAttribute('aria-current'), null)
    assert.equal(await menu.isVisible(), true)
    await consoleToggle.tap()
    assert.equal(await menu.isVisible(), false)
    await page.getByRole('button', { name: 'Maximize panel' }).tap()
    await guide.tap()
    await menu.getByRole('button', { name: /^(Close|Hide) Contents$/ }).tap()
    assert.equal(await consoleToggle.getAttribute('aria-expanded'), 'false')
    assert.equal(await page.locator('main').evaluate(el => el.inert), false)
    await guide.tap()
    await page.getByRole('button', { name: 'Explore data' }).tap()
    const dialog = page.getByRole('dialog', { name: 'Data explorer' })
    await dialog.waitFor()
    await page.keyboard.press('Escape')
    await dialog.waitFor({ state: 'hidden' })
    assert.equal(await menu.isVisible(), true, 'Closing the modal preserves the contents underneath')
    await page.keyboard.press('Escape')
    assert.equal(await menu.isVisible(), false)
    await page.setViewportSize({ width: 1100, height: 760 })
    await page.getByRole('button', { name: /Developer Console/ }).click()
    assert.equal(await menu.isVisible(), true, 'Desktop contents remain open beside the console')
  } finally { await page.close() }
})

test('narrow drawer and console keep the query, history and timings reachable', async () => {
  const page = await browser.newPage({ viewport: { width: 320, height: 640 }, hasTouch: true })
  try {
    await page.goto(url + 'guide/getting-started/')
    await page.locator('[data-example=first] [data-run]').tap()
    const dialog = page.getByRole('dialog', { name: 'Data explorer' })
    await dialog.locator('tbody tr').first().waitFor()
    await dialog.evaluate(el => Promise.all(el.getAnimations().map(animation => animation.finished)))
    assert.equal((await dialog.boundingBox()).width, 320)
    assert.equal(await dialog.getByRole('button', { name: 'Maximize explorer' }).isVisible(), false)
    const title = await dialog.locator('.drawer-title h2').boundingBox()
    const close = await dialog.getByRole('button', { name: 'Close explorer' }).boundingBox()
    assert.ok(title.y < close.y + close.height && close.y < title.y + title.height)
    await page.setViewportSize({ width: 740, height: 360 })
    await dialog.getByRole('button', { name: 'Maximize explorer' }).tap()
    assert.equal((await dialog.boundingBox()).width, 740)
    await dialog.getByRole('button', { name: 'Restore size' }).tap()
    assert.ok((await dialog.boundingBox()).width < 740)
    await page.setViewportSize({ width: 320, height: 640 })
    await dialog.getByRole('button', { name: 'View query in console' }).tap()
    await dialog.waitFor({ state: 'hidden' })
    const panel = page.locator('[data-developer-panel]')
    const status = await panel.getByRole('button', { name: /Developer Console/ }).boundingBox()
    const closePanel = await panel.getByRole('button', { name: 'Close', exact: true }).boundingBox()
    assert.ok(status.y < closePanel.y + closePanel.height && closePanel.y < status.y + status.height)
    const list = page.getByRole('region', { name: 'Request list', exact: true })
    const request = list.getByRole('button').first()
    assert.ok((await list.boundingBox()).height >= (await request.boundingBox()).height)
    await request.tap()
    await page.getByRole('tab', { name: 'Timing', exact: true }).tap()
    await page.getByRole('table', { name: 'Measured phases' }).waitFor()
  } finally { await page.close() }
})

test('download, restore into a copy, cancel and confirm deletion of only the chosen file', async () => {
  const page = await browser.newPage()
  await page.goto(url + 'guide/getting-started/')
  await page.getByRole('button', { name: 'Explore data' }).click()
  await page.getByRole('button', { name: 'Create local database' }).click()
  await page.getByLabel('Collection', { exact: true }).selectOption('stations')
  await finished(page)
  assert.ok((await cells(page)).includes('Harbor'))
  await closeExplorer(page)
  await page.getByRole('button', { name: /Developer Console/ }).click()
  await page.getByRole('tab', { name: 'Local database' }).click()
  const database = page.getByRole('combobox', { name: 'Database', exact: true })
  const original = await database.inputValue()
  const download = page.waitForEvent('download')
  await page.getByRole('button', { name: 'Download backup' }).click()
  const saved = await download
  assert.equal(saved.suggestedFilename(), original + '.rdb')
  await page.getByText('Backup downloaded.').waitFor()
  const stats = page.locator('.db-stats')
  await stats.getByText('User collections').waitFor()
  assert.match(await stats.innerText(), /Data file\s+[\d.,]+ MiB/)
  assert.match(await stats.innerText(), /User collections\s+[1-9]\d*/)
  const file = await saved.path()
  const upload = page.getByLabel('Restore backup as a new database')
  await upload.setInputFiles({ name: 'invalid.rdb', mimeType: 'application/octet-stream', buffer: Buffer.from('invalid') })
  await page.locator('.db-tools [role=alert]').waitFor()
  assert.equal(await upload.inputValue(), '')
  assert.equal(await database.inputValue(), original)
  await upload.setInputFiles(file)
  await page.getByText('Backup restored as a separate database.').waitFor()
  const restored = await database.inputValue()
  assert.notEqual(restored, original)
  const journalNames = () => page.evaluate(async () => {
    const root = await navigator.storage.getDirectory()
    const dir = await root.getDirectoryHandle('reddb-browser-journals')
    const names = []
    for await (const name of dir.keys()) names.push(name)
    return names.sort()
  })
  await page.reload()
  await page.getByRole('button', { name: 'Explore data' }).click()
  await page.getByLabel('Collection', { exact: true }).selectOption('stations')
  await finished(page)
  assert.ok((await cells(page)).includes('Harbor'))
  await closeExplorer(page)
  await page.getByRole('button', { name: /Developer Console/ }).click()
  await page.getByRole('tab', { name: 'Local database' }).click()
  assert.equal(await database.inputValue(), restored)
  await page.getByRole('button', { name: 'Delete database' }).click()
  const confirm = page.getByRole('alertdialog')
  assert.ok((await confirm.innerText()).includes(restored + '.rdb'))
  const beforeDelete = await journalNames()
  assert.ok(beforeDelete.includes(restored + '.rdb'))
  await confirm.getByRole('button', { name: 'Cancel' }).click()
  await confirm.waitFor({ state: 'hidden' })
  assert.equal(await database.inputValue(), restored)
  assert.deepEqual(await journalNames(), beforeDelete)
  await page.getByRole('button', { name: 'Delete database' }).click()
  await confirm.getByRole('button', { name: 'Delete file' }).click()
  await page.getByText('Database deleted.').waitFor()
  assert.deepEqual(await database.locator('option').evaluateAll(items => items.map(item => item.value)), ['', original])
  assert.deepEqual(await journalNames(), beforeDelete.filter(file => file !== restored + '.rdb'))
  await database.selectOption(original)
  await page.getByText('Database opened.').waitFor()
  await page.getByRole('tab', { name: 'Queries' }).click()
  await page.getByText('1 query this session').waitFor()
  await page.getByRole('tab', { name: 'Local database' }).click()
  assert.equal(await database.inputValue(), original)
  await page.getByRole('button', { name: 'Delete database' }).click()
  await confirm.getByRole('button', { name: 'Delete file' }).click()
  await page.getByText('Database deleted.').waitFor()
  await page.getByRole('button', { name: 'Explore data' }).click()
  assert.deepEqual(await journalNames(), [])
  await page.getByRole('button', { name: 'Create local database' }).waitFor()
  await closeExplorer(page)
  await page.getByRole('tab', { name: 'Queries' }).click()
  await page.getByText('0 queries this session').waitFor()
  await page.close()
})

test('deleting an older selected file succeeds without a journal directory', async () => {
  const page = await browser.newPage()
  try {
    const name = 'reddb-docs-samples-v1-1'
    await page.addInitScript(name => sessionStorage.setItem('reddb-docs-selected-database', name), name)
    await page.goto(url)
    const remaining = await page.evaluate(async ({ rootUrl, name }) => {
      const root = await navigator.storage.getDirectory()
      const files = await root.getDirectoryHandle('reddb-browser', { create: true })
      await files.getFileHandle(name + '.rdb', { create: true })
      const engine = await import(new URL('browser/docs-engine.js', rootUrl))
      await engine.deleteFile(name)
      return engine.files()
    }, { rootUrl: url, name })
    assert.deepEqual(remaining, [])
  } finally { await page.close() }
})

test('deleting a closed file removes its residual WAL and preserves a neighboring file and WAL', async () => {
  const page = await browser.newPage()
  try {
    const name = 'reddb-docs-samples-v1-1', other = 'reddb-docs-samples-v1-2'
    await page.addInitScript(name => sessionStorage.setItem('reddb-docs-selected-database', name), name)
    await page.goto(url)
    const remaining = await page.evaluate(async ({ rootUrl, name, other }) => {
      const root = await navigator.storage.getDirectory()
      const files = await root.getDirectoryHandle('reddb-browser', { create: true })
      const logs = await root.getDirectoryHandle('reddb-browser-journals', { create: true })
      for (const id of [name, other]) {
        await files.getFileHandle(id + '.rdb', { create: true })
        const wal = await logs.getFileHandle(id + '.rdb', { create: true })
        const writer = await wal.createWritable()
        await writer.write(id)
        await writer.close()
      }
      const engine = await import(new URL('browser/docs-engine.js', rootUrl))
      await engine.deleteFile(name)
      const journals = []
      for await (const [key, file] of logs.entries()) journals.push([key, await (await file.getFile()).text()])
      return [await engine.files(), journals]
    }, { rootUrl: url, name, other })
    assert.deepEqual(remaining, [[other], [[other + '.rdb', other]]])
  } finally { await page.close() }
})
