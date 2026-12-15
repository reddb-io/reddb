import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import { once } from 'node:events'
import { createServer } from 'node:http'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { dirname, extname, resolve, sep } from 'node:path'
import { fileURLToPath } from 'node:url'
import { chromium, firefox, webkit } from 'playwright'
import { controlWorkerClock } from './worker-clock.mjs'

const workspace = resolve(dirname(fileURLToPath(import.meta.url)), '../../..')
const root = resolve(process.env.REDDB_BROWSER_DIST || resolve(workspace, 'packages/browser'))
const prefix = '/src/'
const assets = ['/', ...['index.js', 'protocol.js', 'worker.js', 'wasm/reddb_wasm.js', 'wasm/reddb_wasm_bg.wasm', 'wasm/embedded-host.js', 'wasm/embedded-driver.js', 'wasm/reddb_ffi.wasm'].map(name => prefix + name)]
const browsers = { chromium, firefox }
const selected = (process.env.REDDB_BROWSER_BROWSERS || 'chromium,firefox').split(',').filter(name => browsers[name])
let server, origin, temporary, requests = 0
const providerAttempts = new Map()

before(async () => {
  temporary = await mkdtemp(resolve(tmpdir(), 'reddb-browser-session-'))
  server = createServer(async (request, response) => {
    requests++
    const url = new URL(request.url, 'http://localhost')
    if (url.pathname.startsWith('/provider/') && url.pathname.endsWith('/embeddings')) {
      const attempt = (providerAttempts.get(url.pathname) ?? 0) + 1
      providerAttempts.set(url.pathname, attempt)
      let payload = ''
      for await (const chunk of request) payload += chunk
      const { input, model } = JSON.parse(payload)
      if (model !== 'browser-test' || !Array.isArray(input) || input.join('|') !== 'first|second') return response.writeHead(400).end()
      if (attempt === 1) return response.writeHead(503).end()
      return response.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify({
        model, data: [{ index: 0, embedding: [1, 0] }, { index: 1, embedding: [0, 1] }],
      }))
    }
    if (url.pathname === '/') return response.writeHead(200, { 'Content-Type': 'text/html' }).end('<!doctype html><title>RedDB sessions</title>')
    if (url.pathname === '/offline-notes.js') {
      const example = await readFile(new URL('../examples/offline-notes.js', import.meta.url))
      return response.writeHead(200, { 'Content-Type': 'text/javascript' }).end(example)
    }
    if (url.pathname === '/offline.js') return response.writeHead(200, { 'Content-Type': 'text/javascript' }).end(`
const assets = ${JSON.stringify(assets)}
self.addEventListener('install', event => event.waitUntil(caches.open('session-test').then(cache => cache.addAll(assets))))
self.addEventListener('activate', event => event.waitUntil(self.clients.claim()))
self.addEventListener('fetch', event => event.respondWith(caches.open('session-test').then(cache => cache.match(event.request).then(value => value || Response.error()))))
`)
    const path = resolve(root, `.${url.pathname}`)
    if (!path.startsWith(root + sep)) return response.writeHead(403).end()
    try {
      let body = await readFile(path)
      if (url.pathname === prefix + 'worker.js' && url.searchParams.has('slow-clock')) body = Buffer.from(body.toString() + `
let elapsed = 0
Object.defineProperty(performance, 'now', { value: () => elapsed += 1250 })
`)
      if (url.pathname === prefix + 'worker.js' && url.searchParams.has('quota')) body = Buffer.from(body.toString() + `
FileSystemSyncAccessHandle.prototype.write = () => { throw new DOMException('Test disk full', 'QuotaExceededError') }
`)
      if (url.pathname === prefix + 'worker.js' && url.searchParams.has('faults')) body = Buffer.from(body.toString() + `
const originalWrite = FileSystemSyncAccessHandle.prototype.write
const originalClose = FileSystemSyncAccessHandle.prototype.close
let fault
FileSystemSyncAccessHandle.prototype.write = function(...args) { if (fault === 'write') throw new DOMException('Test disk full', 'QuotaExceededError'); return originalWrite.apply(this, args) }
FileSystemSyncAccessHandle.prototype.close = function(...args) { if (fault === 'close') throw Error('Test close failure'); return originalClose.apply(this, args) }
const dispatch = self.onmessage
self.onmessage = event => { if (event.data?.sessionTestFault) { fault = event.data.mode; event.ports[0].postMessage('ready'); return }; dispatch(event) }
`)
      response.writeHead(200, { 'Content-Type': extname(path) === '.wasm' ? 'application/wasm' : 'text/javascript', 'Cache-Control': 'public, max-age=3600' }).end(body)
    } catch { response.writeHead(404).end() }
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  origin = `http://127.0.0.1:${server.address().port}`
})
after(async () => {
  if (server?.listening) await new Promise(resolve => server.close(resolve))
  if (temporary) await rm(temporary, { recursive: true, force: true })
})

test('scoped ASK denies unrelated SQL, credential reuse and expired sessions', async () => {
  const browser = await chromium.launch()
  try {
    const page = await browser.newPage()
    await page.goto(origin)
    await page.evaluate(async () => {
      const { openEmbedded } = await import('/src/index.js')
      const ask = { baseUrl: location.origin + '/v1', token: 'temporary', model: 'test', expiresAt: Date.UTC(2030, 0, 2) }
      window.sample = await openEmbedded({ allowProviderRequests: { ask } })
    })
    const advance = await controlWorkerClock(page, 'worker.js')
    const before = requests
    await assert.rejects(page.evaluate(() => window.sample.query("ASK 'How many stations?'")), /disabled/)
    await advance(86400000)
    await assert.rejects(page.evaluate(() => window.sample.query('ASK $1', ['How many stations?'])), /disabled/)
    assert.equal(requests, before)
    await advance(-86400000)
    await page.evaluate(async () => {
      await window.sample.query('CREATE TABLE notes (id INTEGER)')
      await window.sample.query('BEGIN')
      await window.sample.query('INSERT INTO notes (id) VALUES (1)')
      await window.sample.clearAskSession()
      await window.sample.query('COMMIT')
    })
    await assert.rejects(page.evaluate(() => window.sample.query('ASK $1', ['How many notes?'])), /disabled/)
    assert.equal(requests, before)
    assert.deepEqual(await page.evaluate(async () => (await window.sample.query('SELECT id FROM notes')).rows), [[1]])
    await page.evaluate(() => window.sample.close())
  } finally { await browser.close() }
})

test('the embedded allocator batches memory growth and preserves live allocations', async () => {
  const module = await WebAssembly.compile(await readFile(resolve(root, 'src/wasm/reddb_ffi.wasm')))
  const imports = {}
  for (const entry of WebAssembly.Module.imports(module)) {
    (imports[entry.module] ??= {})[entry.name] = () => assert.fail('unexpected host call: ' + entry.name)
  }
  const { memory, malloc, free } = new WebAssembly.Instance(module, imports).exports
  let size = memory.buffer.byteLength
  let growths = 0
  const pointers = []
  for (let i = 0; i < 128; i++) {
    const ptr = malloc(60000)
    assert.ok(ptr)
    pointers.push(ptr)
    if (memory.buffer.byteLength !== size) growths++
    size = memory.buffer.byteLength
    new Uint8Array(memory.buffer, ptr, 60000).fill(i)
  }
  for (const [i, ptr] of pointers.entries()) {
    assert.ok(new Uint8Array(memory.buffer, ptr, 60000).every(value => value === i))
    free(ptr)
  }
  assert.ok(growths <= 10, 'expected about eight 1 MiB increments, saw ' + growths)
})

const providerBrowsers = { chromium, firefox, webkit }
for (const name of selected) test(`${name}: SQL comments and whitespace preserve statement results in WASM`, async () => {
  const browser = await browsers[name].launch()
  try {
    const page = await browser.newPage()
    await page.goto(origin)
    const results = await page.evaluate(async () => {
      const { connect } = await import('/src/index.js')
      const db = await connect('memory://')
      try {
        await db.query('CREATE TABLE users (id INTEGER PRIMARY KEY)')
        await db.query('INSERT INTO users (id) VALUES (1)')
        const ids = async sql => (await db.query(sql)).rows.map(row => row.id)
        const block = await ids('/* report */ SELECT id FROM users')
        const line = await ids('-- report\r\nSELECT id FROM users')
        const withQuery = '/* report */ WITH t AS (SELECT id FROM users) SELECT id FROM t'
        const cte = await ids(withQuery)
        const plan = (await db.query('EXPLAIN ' + withQuery)).rows
        const names = plan.filter(row => row.op === 'CteScan').map(row => row.source)
        await db.query('INSERT\tINTO users (id) VALUES (2)')
        const after = await ids('SELECT /* ?s WHERE { */ id FROM users ORDER BY id')
        const sql = '-- report\nWITH t AS (SELECT id FROM users) SELECT id FROM t WHERE id = $1'
        const bound = []
        for (const id of [2, 1]) bound.push((await db.query(sql, [id])).rows.map(row => row.id))
        return { block, line, cte, names, after, bound }
      } finally { await db.close() }
    })
    assert.deepEqual(results, { block: [1], line: [1], cte: [1], names: ['t'], after: [1, 2], bound: [[2], [1]] })
  } finally { await browser.close() }
})

for (const name of selected) test(`${name}: pending offline draft survives an OPFS reopen`, async () => {
  const browser = await browsers[name].launch()
  try {
    const page = await browser.newPage()
    await page.goto(origin)
    await page.evaluate(async () => {
      const { connect } = await import('/src/index.js')
      const { prepareNotes, syncNote } = await import('/offline-notes.js')
      const db = await connect('file:///drafts.rdb')
      await prepareNotes(db)
      await syncNote(db, { query: async () => ({ rows: [{ id: 'one', revision: 'v1', body: 'first' }] }) }, 'one')
      window.localNotes = db
    })
    await page.context().setOffline(true)
    await page.evaluate(async () => {
      const { editNote, readNote } = await import('/offline-notes.js')
      const db = window.localNotes
      await editNote(db, await readNote(db, 'one'), 'offline')
      await db.close()
    })
    await page.context().setOffline(false)
    await page.reload()
    const row = await page.evaluate(async () => {
      const { connect } = await import('/src/index.js')
      const { notes } = await import('/offline-notes.js')
      const db = await connect('file:///drafts.rdb')
      try {
        const drafts = notes(db)
        return { ...await drafts.read('one'), pending: await drafts.pending() }
      }
      finally { await db.close() }
    })
    assert.equal(row.body, 'offline')
    assert.deepEqual(row.pending, ['one'])
    assert.equal(row.base_rev, 'v1')
    assert.notEqual(row.revision, row.base_rev)
  } finally { await browser.close() }
})

for (const name of (process.env.REDDB_BROWSER_BROWSERS || 'chromium,firefox,webkit').split(',')) {
  test(`${name}: probe the packed runtime and storage before choosing a database`, async t => {
    const browser = await providerBrowsers[name].launch()
    try {
      const page = await browser.newPage()
      await page.goto(origin)
      const result = await page.evaluate(async prefix => {
        const { connect, probeBrowser } = await import(prefix + 'index.js')
        const available = await probeBrowser()
        let saved, quota, residue = []
        if (available.persistent) {
          const uri = 'file:///probe-test.rdb'
          const db = await connect(uri)
          try {
            await db.query('CREATE TABLE items (id INTEGER)')
            await db.query('INSERT INTO items (id) VALUES (42)')
            quota = await probeBrowser({ worker: new Worker(prefix + 'worker.js?quota', { type: 'module' }) })
          } finally { await db.close() }
          const reopened = await connect(uri)
          try { saved = (await reopened.query('SELECT id FROM items')).rows[0].id }
          finally { await reopened.close() }
          const root = await navigator.storage.getDirectory()
          for await (const file of root.keys()) if (file.startsWith('reddb-probe-')) residue.push(file)
        }
        Object.defineProperty(navigator, 'storage', { value: undefined })
        const limited = await probeBrowser()
        let denied, answer
        try { await connect('file:///probe-test.rdb') } catch (error) { denied = error.code }
        const memory = await connect('memory://')
        try { answer = (await memory.query('SELECT 42 AS n')).rows[0].n }
        finally { await memory.close() }
        return { available, saved, quota, residue, limited, denied, answer }
      }, prefix)
      t.diagnostic(`${name} probe result ${JSON.stringify(result.available)}`)
      if (name === 'webkit' && !result.available.persistent) {
        assert.ok(['STORAGE_UNSUPPORTED', 'STORAGE_DENIED'].includes(result.available.reason))
      } else {
        assert.deepEqual(result.available, { memory: true, persistent: true, reason: null })
        assert.equal(result.saved, 42)
        assert.equal(result.quota.reason, 'STORAGE_QUOTA')
        assert.deepEqual(result.residue, [])
      }
      assert.deepEqual(result.limited, { memory: true, persistent: false, reason: 'STORAGE_UNSUPPORTED' })
      assert.equal(result.denied, 'STORAGE_UNSUPPORTED')
      assert.equal(result.answer, 42)
    } finally { await browser.close() }
  })
}

for (const name of (process.env.REDDB_BROWSER_BROWSERS || 'chromium,firefox').split(',').filter(name => providerBrowsers[name])) test(`${name}: AUTO EMBED batches rows through the browser provider transport`, async () => {
  const browser = await providerBrowsers[name].launch()
  try {
    const page = await browser.newPage()
    await page.goto(origin)
    const result = await page.evaluate(async ({ prefix, name }) => {
      const { connect } = await import(prefix + 'index.js')
      const endpoint = `SET CONFIG ai.providers.ollama.base_url = '${location.origin}/provider/${name}'`
      // An implicit collection admits both the input rows and their vectors.
      const seed = "INSERT INTO docs (id,body) VALUES (0,'existing')"
      const insert = "INSERT INTO docs (id,body) VALUES (1,'first'),(2,'second') WITH AUTO EMBED (body) USING ollama MODEL 'browser-test'"
      const offline = await connect('memory://')
      let denied, offlineCount
      try {
        await offline.query(endpoint)
        await offline.query(seed)
        try { await offline.query(insert) } catch (error) { denied = error.message }
        offlineCount = (await offline.query('SELECT COUNT(*) AS n FROM docs WHERE id > 0')).rows[0].n
      } finally { await offline.close() }
      const db = await connect('memory://', { allowProviderRequests: true })
      try {
        await db.query(endpoint)
        await db.query('SET CONFIG runtime.ai.transport_retry_base_ms = 1')
        await db.query(seed)
        await db.query(insert)
        const closest = (await db.query('VECTOR SEARCH docs SIMILAR TO [0,1] LIMIT 1')).rows
        let rejected
        try { await db.query("INSERT INTO docs (id,body) VALUES (3,'bad') WITH AUTO EMBED (body) USING ollama MODEL 'invalid'") }
        catch (error) { rejected = error.message }
        const alive = (await db.query('SELECT 1 AS n')).rows[0].n
        return { denied, offlineCount, closest, rejected, alive }
      } finally { await db.close() }
    }, { prefix, name })
    assert.match(result.denied, /provider requests are disabled/)
    assert.equal(result.offlineCount, 0)
    assert.equal(result.closest.length, 1)
    assert.equal(result.closest[0].content, 'second')
    assert.match(result.rejected, /HTTP status 400/)
    assert.equal(result.alive, 1)
    assert.equal(providerAttempts.get(`/provider/${name}/embeddings`), 3)
  } finally { await browser.close() }
})

for (const name of selected) test(`${name}: scoped inspection is read-only and survives an offline browser restart`, { timeout: 120_000 }, async () => {
  const profile = await mkdtemp(resolve(temporary, 'inspection-'))
  let context
  const port = server.address().port
  async function inspect(page) {
    return page.evaluate(async prefix => {
      const { openDatabase, openEmbedded } = await import(prefix + 'index.js')
      const db = await openDatabase({ name: 'inspection' })
      const scopes = [{ table: 'files', field: 'tenant_id', value: 'first' }]
      let catalog, result, all
      const denied = []
      try {
        catalog = await db.catalog()
        result = await db.readQuery("SELECT body FROM files WHERE tenant_id = 'second' OR 1 = 1 ORDER BY id LIMIT 1", [], scopes)
        for (const sql of ['DELETE FROM files', 'BEGIN', 'SELECT * FROM files; DELETE FROM files']) {
          try { await db.readQuery(sql, [], scopes); denied.push(false) } catch { denied.push(true) }
        }
        try { await db.readQuery('SELECT * FROM files', [], []); denied.push(false) } catch { denied.push(true) }
        all = await db.query('SELECT body FROM files ORDER BY id')
      } finally { await db.close() }
      const owner = await openEmbedded({ name: 'inspection' })
      try {
        return {
          catalog, result, denied, all,
          count: await owner.query('SELECT COUNT(*) AS n FROM files'),
          groups: await owner.query('SELECT tenant_id, COUNT(*) AS n FROM files GROUP BY tenant_id ORDER BY tenant_id'),
          window: await owner.query('SELECT ROW_NUMBER() OVER (ORDER BY id) AS pos FROM files ORDER BY id'),
          distinct: await owner.query('SELECT DISTINCT tenant_id FROM files ORDER BY tenant_id'),
          scalar: await owner.query('SELECT $1 + 2 AS n', [5]),
        }
      } finally { await owner.close() }
    }, prefix)
  }
  try {
    context = await browsers[name].launchPersistentContext(profile, { headless: true })
    let page = await context.newPage(); await page.goto(origin)
    await page.evaluate(async prefix => {
      const { openDatabase } = await import(prefix + 'index.js')
      const db = await openDatabase({ name: 'inspection', create: true })
      try {
        await db.query('CREATE TABLE files (id INTEGER PRIMARY KEY, tenant_id TEXT NOT NULL, body TEXT)')
        await db.query('INSERT INTO files VALUES (1, $1, $2), (2, $3, $4)', ['second', 'other campaign', 'first', 'my clue'])
      } finally { await db.close() }
    }, prefix)
    const expected = await inspect(page)
    assert.deepEqual(expected.result.rows, [['my clue']])
    assert.deepEqual(expected.denied, [true, true, true, true])
    assert.deepEqual(expected.all.rows, [['other campaign'], ['my clue']])
    assert.deepEqual(expected.count.rows, [[2]])
    assert.deepEqual(expected.groups.rows, [['first', 1], ['second', 1]])
    assert.deepEqual(expected.window.rows, [[1], [2]])
    assert.deepEqual(expected.distinct.rows, [['first'], ['second']])
    assert.deepEqual(expected.scalar.rows, [[7]])
    assert.equal(expected.catalog.rows.length, 3)
    await page.evaluate(async () => { await navigator.serviceWorker.register('/offline.js'); await navigator.serviceWorker.ready })
    await page.waitForFunction(() => navigator.serviceWorker.controller)
    await context.close()
    await new Promise(resolve => server.close(resolve))
    const before = requests
    context = await browsers[name].launchPersistentContext(profile, { headless: true, offline: true })
    page = await context.newPage(); await page.goto(origin)
    assert.deepEqual(await inspect(page), expected)
    assert.equal(requests, before)
  } finally {
    await context?.close()
    if (!server.listening) { server.listen(port, '127.0.0.1'); await once(server, 'listening') }
  }
})

for (const name of selected) {
  test(`${name}: sessions release real file locks, recover peer commits and fence stale handles`, async () => {
    const browser = await browsers[name].launch({ headless: true })
    try {
      const context = await browser.newContext()
      const first = await context.newPage(), second = await context.newPage()
      await first.goto(origin); await second.goto(origin)
      await first.evaluate(async prefix => {
        const { createDatabaseSession } = await import(prefix + 'index.js')
        window.session = await createDatabaseSession()
        window.database = await session.openDatabase({ name: 'session-peer', create: true })
        await database.query('CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL)')
        await database.query('INSERT INTO notes VALUES ($1, $2)', [1, 'committed'])
      }, prefix)
      const busy = await second.evaluate(async prefix => {
        const { createDatabaseSession } = await import(prefix + 'index.js')
        window.session = await createDatabaseSession()
        try { await session.openDatabase({ name: 'session-peer' }); return null }
        catch (error) { return error.code }
      }, prefix)
      assert.equal(busy, 'FILE_BUSY')
      await first.evaluate(async () => {
        await database.query('BEGIN')
        await database.query('UPDATE notes SET body = $1', ['uncommitted'])
        window.old = database
        await database.close()
      })
      const rows = await second.evaluate(async () => {
        const database = await session.openDatabase({ name: 'session-peer' })
        try {
          const rows = (await database.query('SELECT body FROM notes')).rows
          await database.query('UPDATE notes SET body = $1', ['peer commit'])
          return rows
        } finally { await database.close() }
      })
      assert.deepEqual(rows, [['committed']])
      const recovered = await first.evaluate(async () => {
        const database = await session.openDatabase({ name: 'session-peer' })
        try {
          let stale
          try { await old.query('DELETE FROM notes') } catch (error) { stale = error.code }
          await old.close()
          return { stale, rows: (await database.query('SELECT body FROM notes')).rows }
        } finally { await database.close(); await session.close() }
      })
      assert.deepEqual(recovered, { stale: 'CLOSED', rows: [['peer commit']] })
      await second.evaluate(() => session.close())
    } finally { await browser.close() }
  })

  test(`${name}: write and close failures preserve committed state and fence uncertain ownership`, async () => {
    const browser = await browsers[name].launch({ headless: true })
    try {
      const page = await browser.newPage()
      await page.goto(origin)
      const result = await page.evaluate(async prefix => {
        const { createDatabaseSession } = await import(prefix + 'index.js')
        const worker = new Worker(prefix + 'worker.js?faults', { type: 'module' })
        const session = await createDatabaseSession({ worker })
        const fault = async mode => {
          const channel = new MessageChannel()
          const ready = new Promise(resolve => { channel.port1.onmessage = resolve })
          worker.postMessage({ sessionTestFault: true, mode }, [channel.port2])
          await ready
          channel.port1.close()
        }
        let database = await session.openDatabase({ name: 'session-failure', create: true })
        await database.query('CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL)')
        await database.query('INSERT INTO notes VALUES (1, $1)', ['before failure'])
        await fault('write')
        let writeFailed = false, readFenced = false
        try { await database.query('UPDATE notes SET body = $1', ['must not be acknowledged']) } catch { writeFailed = true }
        try { await database.query('SELECT body FROM notes') } catch { readFenced = true }
        await database.close()
        await fault(null)
        database = await session.openDatabase({ name: 'session-failure' })
        const afterWrite = (await database.query('SELECT body FROM notes')).rows
        await fault('close')
        let closeFailed = false, sessionFenced
        try { await database.close() } catch { closeFailed = true }
        try { await session.openDatabase({ name: 'session-failure' }) } catch (error) { sessionFenced = error.code }
        await session.close()
        return { writeFailed, readFenced, afterWrite, closeFailed, sessionFenced }
      }, prefix)
      assert.deepEqual(result, { writeFailed: true, readFenced: true, afterWrite: [['before failure']], closeFailed: true, sessionFenced: 'CLOSED' })
      await page.waitForFunction(async () => !(await navigator.locks.query()).held.some(lock => lock.name === 'reddb-browser:session-failure'))
      const rows = await page.evaluate(async prefix => {
        const { openDatabase } = await import(prefix + 'index.js')
        const database = await openDatabase({ name: 'session-failure' })
        try { return (await database.query('SELECT body FROM notes')).rows }
        finally { await database.close() }
      }, prefix)
      assert.deepEqual(rows, [['before failure']])
    } finally { await browser.close() }
  })

  test(`${name}: a reusable session recovers committed data after an offline browser restart with the host stopped`, async () => {
    const profile = resolve(temporary, name)
    let context = await browsers[name].launchPersistentContext(profile, { headless: true })
    const boot = page => page.evaluate(async prefix => {
      const { createDatabaseSession } = await import(prefix + 'index.js')
      const session = await createDatabaseSession()
      try {
        let database = await session.openDatabase({ name: 'session-offline', create: true })
        await database.query('CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL)')
        const before = (await database.query('SELECT id FROM notes')).rows.length
        await database.query('INSERT INTO notes VALUES ($1, $2)', [before + 1, 'offline-' + before])
        await database.close()
        database = await session.openDatabase({ name: 'session-offline' })
        try { return (await database.query('SELECT body FROM notes ORDER BY id')).rows }
        finally { await database.close() }
      } finally { await session.close() }
    }, prefix)
    try {
      let page = await context.newPage()
      await page.goto(origin)
      assert.deepEqual(await boot(page), [['offline-0']])
      await page.evaluate(() => navigator.serviceWorker.register('/offline.js'))
      await page.waitForFunction(() => navigator.serviceWorker.controller)
      await context.close()
      const { port } = server.address()
      await new Promise(resolve => server.close(resolve))
      try {
        const before = requests
        for (const count of [2, 3]) {
          context = await browsers[name].launchPersistentContext(profile, { headless: true, offline: true })
          page = await context.newPage()
          await page.goto(origin)
          assert.deepEqual(await boot(page), Array.from({ length: count }, (_, index) => ['offline-' + index]))
          await context.close()
        }
        assert.equal(requests, before)
      } finally { server.listen(port, '127.0.0.1'); await once(server, 'listening') }
    } finally { await context.close() }
  })
}

test('Chromium: compare fresh Workers and reusable sessions for the same 300 kB committed write', { skip: !process.env.REDDB_BROWSER_BENCHMARK, timeout: 120000 }, async () => {
  const browser = await chromium.launch({ headless: true })
  try {
    const page = await browser.newPage()
    await page.goto(origin)
    const result = await page.evaluate(async prefix => {
      const { createDatabaseSession, openDatabase } = await import(prefix + 'index.js')
      const payload = 'x'.repeat(300000), fresh = [], reused = []
      const session = await createDatabaseSession()
      const prepare = async (db, index) => {
        await db.query('CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL)')
        await db.query('BEGIN')
        await db.query('DELETE FROM notes WHERE id = 1')
        await db.query('INSERT INTO notes VALUES (1, $1)', [payload + index])
        await db.query('COMMIT')
      }
      try {
        for (let index = 0; index < 12; index++) {
          for (const mode of index % 2 ? ['reused', 'fresh'] : ['fresh', 'reused']) {
            const start = performance.now()
            const db = mode === 'fresh' ? await openDatabase({ name: 'benchmark-fresh', create: true }) : await session.openDatabase({ name: 'benchmark-reused', create: true })
            try { await prepare(db, index) } finally { await db.close() }
            if (index > 1) (mode === 'fresh' ? fresh : reused).push(performance.now() - start)
          }
        }
      } finally { await session.close() }
      return { fresh, reused }
    }, prefix)
    console.log('300 kB open / commit / close, same file history and alternating order (ms):', result)
  } finally { await browser.close() }
})

for (const name of selected) test(`${name}: native Vault transactions, file-release keys, lock and restart`, { timeout: 120_000 }, async () => {
  const profile = await mkdtemp(resolve(temporary, 'vault-'))
  let context
  try {
    context = await browsers[name].launchPersistentContext(profile, { headless: true })
    let page = await context.newPage(); await page.goto(origin)
    const result = await page.evaluate(async prefix => {
      const { createDatabaseSession } = await import(prefix + 'index.js')
      const session = await createDatabaseSession()
      let db = await session.openDatabase({ name: 'private-vault', create: true })
      try {
        const initial = await db.vault.status()
        await db.vault.unlock('local master password', { create: true })
        await db.query('CREATE TABLE profiles (label TEXT)')
        await db.query('BEGIN')
        await db.query('INSERT INTO profiles VALUES ($1)', ['saved admin'])
        await db.vault.put('connection:admin', 'private admin credential')
        await db.query('COMMIT')
        await db.query('BEGIN')
        await db.vault.put('connection:admin', 'abandoned credential')
        await db.close()
        db = await session.openDatabase({ name: 'private-vault' })
        const restored = await db.vault.reveal('connection:admin')
        const unlocked = await db.vault.status()
        const backup = await db.exportBackup()
        const raw = new TextDecoder().decode(backup)
        const plaintext = ['local master password', 'private admin credential', 'abandoned credential'].some(value => raw.includes(value))
        await db.vault.lock()
        let locked
        try { await db.vault.reveal('connection:admin') } catch (error) { locked = error.code }
        const rows = await db.query('SELECT label FROM profiles')
        let wrong
        try { await db.vault.unlock('wrong password', { create: true }) } catch (error) { wrong = error.code }
        await db.vault.unlock('local master password')
        await db.query('BEGIN')
        await db.vault.delete('connection:admin')
        await db.query('ROLLBACK')
        return { initial, restored, unlocked, plaintext, locked, wrong, rows, keys: await db.vault.keys() }
      } finally { await db.close(); await session.close() }
    }, prefix)
    assert.deepEqual(result, {
      initial: { initialized: false, locked: true },
      restored: 'private admin credential', unlocked: { initialized: true, locked: false },
      plaintext: false, locked: 'VAULT_LOCKED', wrong: 'VAULT_AUTHENTICATION_FAILED',
      rows: { columns: ['label'], rows: [['saved admin']] }, keys: ['connection:admin'],
    })
    await context.close()
    context = await browsers[name].launchPersistentContext(profile, { headless: true })
    page = await context.newPage(); await page.goto(origin)
    const reopened = await page.evaluate(async prefix => {
      const { openDatabase } = await import(prefix + 'index.js')
      const db = await openDatabase({ name: 'private-vault' })
      try {
        const status = await db.vault.status()
        await db.vault.unlock('local master password')
        return { status, secret: await db.vault.reveal('connection:admin') }
      } finally { await db.close() }
    }, prefix)
    assert.deepEqual(reopened, { status: { initialized: true, locked: true }, secret: 'private admin credential' })
  } finally { await context?.close() }
})

for (const name of selected) test(`${name}: native embedded RPC commits survive worker loss and reopen`, async () => {
  const browser = await browsers[name].launch()
  try {
    const page = await browser.newPage()
    await page.goto(origin)
    const result = await page.evaluate(async prefix => {
      const { openEmbedded } = await import(prefix + 'index.js')
      const worker = new Worker(prefix + 'worker.js', { type: 'module' })
      const options = { name: 'direct-embedded' }
      const db = await openEmbedded({ ...options, create: true, worker })
      const { version } = await db.invoke('version')
      let busy
      try { await openEmbedded(options) } catch (error) { busy = error.code }
      await db.query('CREATE TABLE items (id INTEGER, label TEXT)')
      await db.query('INSERT INTO items (id, label) VALUES ($1,$2)', [7, 'committed'])
      await db.invoke('tx.begin')
      await db.invoke('insert', { collection: 'items', payload: { id: 8, label: 'discarded' } })
      await db.invoke('tx.rollback')
      const projected = await db.query('SELECT b.label, a.id FROM items a JOIN items b ON a.id = b.id')
      // Simulate losing the owner before its close-time checkpoint.
      worker.terminate()
      await navigator.locks.request('reddb-browser:' + options.name, () => {})
      const next = await openEmbedded(options)
      try {
        return { version, busy, projected, recovered: await next.query('SELECT COUNT(*) AS n FROM items') }
      } finally { await next.close() }
    }, prefix)
    const manifest = JSON.parse(await readFile(resolve(root, 'package.json'), 'utf8'))
    const engine = JSON.parse(await readFile(resolve(workspace, 'package.json'), 'utf8'))
    assert.equal(manifest.name, '@reddb-io/browser')
    assert.equal(manifest.version, engine.version)
    assert.equal(result.version, engine.version)
    assert.equal(result.busy, 'FILE_BUSY')
    assert.deepEqual(result.projected.columns, ['b.label', 'a.id'])
    assert.deepEqual(result.projected.rows, [['committed', 7]])
    assert.deepEqual(result.recovered.rows, [[1]])
  } finally { await browser.close() }
})

for (const name of selected) test(`${name}: embedded GROUP BY at the native radix threshold`, async () => {
  const browser = await browsers[name].launch()
  try {
    const page = await browser.newPage()
    await page.goto(origin)
    const [plain, ordered] = await page.evaluate(async prefix => {
      const { openEmbedded } = await import(prefix + 'index.js')
      const db = await openEmbedded({ memoryBudgetBytes: 512 * 1024 * 1024 })
      try {
        await db.query('CREATE TABLE events (bucket INTEGER, amount INTEGER)')
        // At 65,536 rows the native ordered and unordered plans both spawn workers.
        const values = Array(512).fill('(1,3),(2,5)').join(',')
        for (let i = 0; i < 64; i++) await db.query('INSERT INTO events (bucket, amount) VALUES ' + values)
        const sql = 'SELECT bucket, COUNT(*) AS n, SUM(amount) AS total FROM events GROUP BY bucket'
        return [(await db.query(sql)).rows, (await db.query(sql + ' ORDER BY bucket')).rows]
      } finally { await db.close() }
    }, prefix)
    const expected = [[1, 32768, 98304], [2, 32768, 163840]]
    assert.deepEqual(plain.sort((a, b) => a[0] - b[0]), expected)
    assert.deepEqual(ordered, expected)
  } finally { await browser.close() }
})

for (const name of selected) test(`${name}: embedded backups retain committed data and leave the owner and transaction live`, async () => {
  const browser = await browsers[name].launch()
  try {
    const page = await browser.newPage()
    await page.goto(origin)
    const result = await page.evaluate(async prefix => {
      const { openEmbedded } = await import(prefix + 'index.js')
      const db = await openEmbedded({ name: 'source', create: true })
      try {
        await db.query('CREATE TABLE items (id INTEGER)')
        await db.query('INSERT INTO items (id) VALUES (1)')
        await db.query('CREATE TIMESERIES ticks')
        await db.query("INSERT INTO ticks (metric, value, timestamp) VALUES ('GIG-LHR', 81525, 1780876800000000001)")
        const cache = db.cache('fares')
        await cache.put('route', 'owner', { ttl_ms: 30_000 })
        await db.invoke('tx.begin')
        await db.invoke('insert', { collection: 'items', payload: { id: 2 } })
        const backup = await db.exportBackup()
        const rows = async handle => (await handle.query('SELECT id FROM items ORDER BY id')).rows
        let busy, exists, invalid
        try { await openEmbedded({ name: 'source', backup }) } catch (error) { busy = error.code }
        const copy = await openEmbedded({ name: 'copy', backup })
        let restored, point
        try {
          restored = await rows(copy)
          point = (await copy.query('SELECT timestamp, value FROM ticks')).rows
        } finally { await copy.close() }
        try { await openEmbedded({ name: 'copy', backup }) } catch (error) { exists = error.code }
        try { await openEmbedded({ name: 'damaged', backup: new Uint8Array([1, 2, 3]) }) }
        catch { try { await openEmbedded({ name: 'damaged' }) } catch (error) { invalid = error.code } }
        await db.invoke('tx.commit')
        return { restored, point, committed: await rows(db), busy, exists, invalid,
          cached: new TextDecoder().decode(await cache.get('route')) }
      } finally { await db.close() }
    }, prefix)
    assert.deepEqual(result, { restored: [[1]], point: [[{ $uint: '1780876800000000001' }, 81525]],
      committed: [[1], [2]], busy: 'FILE_BUSY',
      exists: 'DATABASE_EXISTS', invalid: 'DATABASE_NOT_FOUND', cached: 'owner' })
  } finally { await browser.close() }
})

for (const name of selected) test(`${name}: native JS driver helpers and lossless parameters in each embedded mode`, async () => {
  const browser = await browsers[name].launch()
  try {
    const page = await browser.newPage()
    await page.goto(origin)
    const result = await page.evaluate(async prefix => {
      const { connect } = await import(prefix + 'index.js')
      const rows = []
      for (const uri of ['memory://', 'tmp://', 'file:///nested/sdk.rdb']) {
        const db = await connect(uri)
        try {
          await db.query('CREATE TABLE items (id INTEGER, name TEXT)')
          await db.bulkInsert('items', [{ id: 1, name: 'one' }, { id: 2, name: 'two' }])
          const count = await db.query('SELECT COUNT(*) AS n FROM items')
          const exact = await db.query('SELECT $1 AS n', 9007199254740993n)
          rows.push([count.rows[0].n, exact.rows[0].n])
        } finally { await db.close() }
      }
      return rows
    }, prefix)
    assert.deepEqual(result, Array.from({ length: 3 }, () => [2, 9007199254740993n]))
  } finally { await browser.close() }
})

for (const name of selected) test(`${name}: a sampled slow query keeps its embedded session usable`, async () => {
  const browser = await browsers[name].launch()
  try {
    const page = await browser.newPage()
    await page.goto(origin)
    const rows = await page.evaluate(async prefix => {
      const { openEmbedded } = await import(prefix + 'index.js')
      const worker = new Worker(prefix + 'worker.js?slow-clock', { type: 'module' })
      const db = await openEmbedded({ name: 'slow-query', create: true, worker })
      try {
        await db.query('CREATE TABLE sample (id INTEGER)')
        return (await db.query('SELECT COUNT(*) AS n FROM sample')).rows
      } finally { await db.close() }
    }, prefix)
    assert.deepEqual(rows, [[0]])
  } finally { await browser.close() }
})

for (const name of selected) test(`${name}: embedded initialization runs only when the database is created`, async () => {
  const browser = await browsers[name].launch()
  try {
    const page = await browser.newPage()
    await page.goto(origin)
    const result = await page.evaluate(async prefix => {
      const { openEmbedded } = await import(prefix + 'index.js')
      const options = { name: 'seeded', create: true, initialSql: [
        'CREATE TABLE items (id INTEGER PRIMARY KEY)',
        'INSERT INTO items (id) VALUES (1), (2)',
      ] }
      // A failed initializer must release ownership and let the next open retry.
      let rejected = false
      try { await openEmbedded({ ...options, initialSql: [...options.initialSql, 'SELECT FROM WHERE'] }) }
      catch { rejected = true }
      let missing
      try { await (await openEmbedded({ name: options.name })).close() }
      catch (error) { missing = error.code }
      let db = await openEmbedded(options)
      let initial
      try {
        initial = (await db.query('SELECT id FROM items ORDER BY id')).rows
        await db.query('DELETE FROM items')
      } finally { await db.close() }
      db = await openEmbedded(options)
      try {
        return { rejected, missing, initial, reopened: (await db.query('SELECT id FROM items')).rows }
      } finally { await db.close() }
    }, prefix)
    assert.deepEqual(result, { rejected: true, missing: 'DATABASE_NOT_FOUND', initial: [[1], [2]], reopened: [] })
  } finally { await browser.close() }
})

for (const name of selected) test(`${name}: edited fares reopen offline and the native L1 expires during inactivity`, { timeout: 120_000 }, async () => {
  const profile = await mkdtemp(resolve(temporary, 'fare-series-'))
  const port = server.address().port
  let context
  try {
    context = await browsers[name].launchPersistentContext(profile, { headless: true })
    let page = await context.newPage()
    await page.goto(origin)
    await page.evaluate(async prefix => {
      const { connect, openDatabase } = await import(prefix + 'index.js')
      const legacy = await openDatabase({ name: 'fare-lab', create: true })
      try {
        await legacy.query('CREATE TABLE flight_fare_quotes (quoted_at_ms INTEGER PRIMARY KEY, route TEXT NOT NULL, fare_cents INTEGER NOT NULL)')
        await legacy.query("INSERT INTO flight_fare_quotes (quoted_at_ms, route, fare_cents) VALUES (1780790400000,'GIG-LHR',112800)")
        await legacy.query('UPDATE flight_fare_quotes SET fare_cents = 90000 WHERE quoted_at_ms = 1780790400000')
      } finally { await legacy.close() }
      const db = await connect('file:///fare-lab.rdb')
      try {
        await db.query('SET CONFIG cache.blob.l2_bytes_max = 0')
        const [quote] = (await db.query('SELECT fare_cents,quoted_at_ms FROM flight_fare_quotes WHERE quoted_at_ms = 1780790400000')).rows
        const time = BigInt(quote.quoted_at_ms) * 1_000_000n
        await db.query('CREATE TIMESERIES fare_ticks')
        for (const [route, price, timestamp] of [['GIG-LHR', 400, time - 1n], ['GIG-LHR', quote.fare_cents, time], ['LHR-GIG', 999, time]]) {
          await db.query('INSERT INTO fare_ticks (metric, value, tags, timestamp) VALUES ($1,$2,$3,$4)', route, price, { source: 'edited' }, timestamp)
        }
      } finally { await db.close() }
      await navigator.serviceWorker.register('/offline.js')
      await navigator.serviceWorker.ready
    }, prefix)
    await page.waitForFunction(() => navigator.serviceWorker.controller)
    await context.close()
    await new Promise(resolve => server.close(resolve))
    context = await browsers[name].launchPersistentContext(profile, { headless: true, offline: true })
    page = await context.newPage()
    const before = requests
    await page.goto(origin)
    await page.evaluate(async prefix => {
      const { connect } = await import(prefix + 'index.js')
      // Firefox reports the supplied worker's relative URL to Playwright.
      const worker = new Worker(prefix + 'worker.js', { type: 'module' })
      window.fares = await connect('file:///fare-lab.rdb', { worker })
      const cache = fares.cache('fares')
      window.getFare = async () => {
        const hit = await cache.get('GIG-LHR')
        if (hit) return ['HIT', JSON.parse(new TextDecoder().decode(hit))]
        const time = 1780790400000000000n
        const { rows } = await fares.query('SELECT * FROM fare_ticks WHERE metric = $1 AND timestamp >= $2 AND timestamp <= $3 ORDER BY timestamp DESC', 'GIG-LHR', time, time)
        const result = rows.map(p => [p.metric, p.value, p.timestamp.toString(), p.tags.source])
        await cache.put('GIG-LHR', JSON.stringify(result), { ttl_ms: 30_000 })
        return ['MISS', result]
      }
    }, prefix)
    const expected = [['GIG-LHR', 90000, '1780790400000000000', 'edited']]
    const advance = await controlWorkerClock(page, 'worker.js')
    assert.deepEqual(await page.evaluate(() => getFare()), ['MISS', expected])
    await advance(29_999)
    assert.deepEqual(await page.evaluate(() => getFare()), ['HIT', expected])
    const cdp = name === 'chromium' ? await context.newCDPSession(page) : null
    if (cdp) await cdp.send('Page.setWebLifecycleState', { state: 'frozen' })
    if (cdp) await cdp.send('Page.setWebLifecycleState', { state: 'active' })
    await advance(1)
    assert.deepEqual(await page.evaluate(() => getFare()), ['MISS', expected])
    const afterInvalidation = await page.evaluate(async () => {
      const cache = fares.cache('fares')
      await cache.invalidate('GIG-LHR')
      const value = await cache.get('GIG-LHR')
      await fares.close()
      return value
    })
    assert.equal(afterInvalidation, null)
    assert.equal(requests, before)
  } finally {
    await context?.close()
    if (!server.listening) { server.listen(port, '127.0.0.1'); await once(server, 'listening') }
  }
})

for (const name of selected) test(`${name}: directed paths preserve native parallel edge identity and graph policy`, async () => {
  const browser = await browsers[name].launch()
  try {
    const page = await browser.newPage()
    await page.goto(origin)
    const result = await page.evaluate(async prefix => {
      const { openEmbedded } = await import(prefix + 'index.js')
      const db = await openEmbedded()
      const query = async sql => (await db.query(sql)).rows
      try {
        for (const graph of ['flight_network', 'foreign_network']) {
          await query('CREATE GRAPH ' + graph)
          await query(`INSERT INTO ${graph} NODE (label) VALUES ('LIS'),('MAD'),('FCO'),('CIA')`)
        }
        const insert = async (graph, legs) => {
          const ids = new Map(await query(`SELECT label, rid FROM ${graph}`))
          for (const [from, to, weight, flight] of legs) {
            await query(`INSERT INTO ${graph} EDGE (label,from_rid,to_rid,weight,flight) VALUES ('flight',${ids.get(from)},${ids.get(to)},${weight},${flight})`)
          }
        }
        await insert('flight_network', [['LIS','FCO',500,1],['LIS','MAD',80,2],['LIS','MAD',25,3],['MAD','FCO',50,4]])
        await insert('foreign_network', [['LIS','FCO',1,5],['FCO','LIS',1,6]])
        const ids = new Map((await query("SELECT rid, flight FROM flight_network WHERE label='flight'")).map(([rid, flight]) => [String(rid), flight]))
        const path = async (algorithm, sources, targets, allowed) => {
          const args = [sources, targets, ...(allowed ? [allowed] : [])].map(list => "'" + JSON.stringify(list) + "'")
          const rows = await query(`SELECT * FROM directed_path_edges(flight_network, '${algorithm}', ${args.join(',')}) ORDER BY step`)
          return rows.map(([step, rid, from, to, weight]) => [step, ids.get(String(rid)), from, to, weight])
        }
        const best = () => path('dijkstra', ['CIA','LIS'], ['CIA-X','FCO'])
        const sql = `SELECT * FROM directed_path_edges(flight_network,'dijkstra','["LIS"]','["FCO"]')`
        const sliced = await query(sql + ' ORDER BY step LIMIT 1 OFFSET 1')
        if (sliced.length !== 1 || sliced[0][0] !== 2) throw new Error('Incorrect route slice')
        let rejected = false
        try { await query(sql + ' WHERE step = 2') } catch (error) {
          rejected = String(error).includes('directed_path_edges supports SELECT')
        }
        if (!rejected) throw new Error('Unsupported route filter was silently accepted')
        const observations = [await best(), await path('bfs',['LIS'],['FCO']), await path('dijkstra',['FCO'],['LIS']), await path('dijkstra',['LIS'],['FCO'],['LIS','FCO'])]
        await query("CREATE POLICY visible_nodes ON NODES OF flight_network USING (label != 'MAD')")
        await query("CREATE POLICY visible_edges ON EDGES OF flight_network USING (true)")
        await query('ALTER TABLE flight_network ENABLE ROW LEVEL SECURITY')
        observations.push(await best())
        return observations
      } finally { await db.close() }
    }, prefix)
    const direct = [[1, 1, 'LIS', 'FCO', 500]]
    assert.deepEqual(result, [[[1, 3, 'LIS', 'MAD', 25], [2, 4, 'MAD', 'FCO', 50]], direct, [], direct, direct])
  } finally { await browser.close() }
})
