import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { once } from 'node:events'
import { createServer } from 'node:http'
import { copyFile, cp, mkdtemp, readFile, writeFile, rm, readdir } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { dirname, extname, resolve, sep } from 'node:path'
import { fileURLToPath } from 'node:url'
import { after, before, test } from 'node:test'
import { build } from 'vite'
import { chromium, firefox } from 'playwright'
import { connect as connectNative } from '../../../drivers/js/src/index.js'
import { exerciseEmbedded } from './embedded-parity.mjs'

const packageRoot = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const root = resolve(packageRoot, '../..')
let temporary
let server
let origin
let distribution
let requests = 0
const parameterText = "O'Reilly'); DELETE FROM todos; --\0🦊"

async function files(directory, prefix = '') {
  const result = []
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    const name = `${prefix}${entry.name}`
    if (entry.isDirectory()) result.push(...await files(resolve(directory, entry.name), `${name}/`))
    else result.push(name)
  }
  return result
}

before(async () => {
  temporary = await mkdtemp(resolve(tmpdir(), 'reddb-browser-package-'))
  const source = process.env.REDDB_BROWSER_PACKAGE
  const packed = JSON.parse(execFileSync('npm', ['pack', ...(source ? [source] : []), '--json', '--pack-destination', temporary], { cwd: packageRoot, encoding: 'utf8' }))[0]
  const included = packed.files.map(({ path }) => path)
  for (const file of ['src/index.js', 'src/index.d.ts', 'src/protocol.js', 'src/worker.js', 'src/wasm/reddb_wasm.js', 'src/wasm/reddb_wasm_bg.wasm', 'src/wasm/reddb_ffi.wasm', 'src/wasm/embedded-driver.js', 'src/wasm/embedded-host.js', 'LICENSE']) assert.ok(included.includes(file), `package is missing ${file}`)
  assert.ok(!included.some((path) => path.startsWith('test/') || path.includes('conformance')), 'test-only engine artifacts must not ship')
  await writeFile(resolve(temporary, 'package.json'), JSON.stringify({ name: 'browser-consumer', private: true, type: 'module' }))
  execFileSync('npm', ['install', '--ignore-scripts', '--package-lock=false', '--no-audit', '--no-fund', resolve(temporary, packed.filename)], { cwd: temporary, stdio: 'pipe' })
  await writeFile(resolve(temporary, 'index.html'), '<!doctype html><meta charset="utf-8"><title>RedDB package consumer</title><script type="module" src="/main.ts"></script>')
  await writeFile(resolve(temporary, 'worker.d.ts'), "declare module '*?worker' { const Constructor: { new(): Worker }; export default Constructor }")
  await writeFile(resolve(temporary, 'main.ts'), `
import { connect, createRuntime, createInteropRuntime, createDatabaseSession, openArtifact, openDatabase, restoreDatabase, type QueryParameter } from '@reddb-io/browser'
import RedDBWorker from '@reddb-io/browser/worker?worker'
const parameterText = ${JSON.stringify(parameterText)}
declare global { interface Window { result: Promise<unknown> } }
window.result = (async () => {
  const embedded = await connect('file:///packed/embedded.rdb', { worker: new RedDBWorker() })
  try {
    await embedded.query('CREATE TABLE IF NOT EXISTS demo (id INTEGER)')
    const result = await embedded.query('SELECT COUNT(*) AS n FROM demo a JOIN demo b ON a.id = b.id')
    if (result.rows[0].n !== 0) throw new Error('Incorrect native embedded JOIN result')
  } finally { await embedded.close() }
  const runtime = await createRuntime({ worker: new RedDBWorker() })
  try {
    const info = await runtime.info()
    if (info.abiVersion !== 1 || !info.capabilities.storedQueries || info.capabilities.storedQueryMode !== 'read-write-tables' || !info.capabilities.queryParameters || !info.capabilities.databaseBackups) throw new Error('Incorrect runtime capabilities')
    const result = await runtime.executeScalar('SELECT 6 * 7 AS answer')
    if (result.rows[0][0] !== 42) throw new Error('Incorrect scalar result')
  } finally { await runtime.close() }
  const bridge = createInteropRuntime({ worker: new RedDBWorker() })
  try {
    const result = await bridge.invoke('executeScalar', { sql: 'SELECT * FROM people' })
    if (result.ok || result.error.code !== 'QUERY_UNSUPPORTED') throw new Error('Incorrect interop error')
  } finally { bridge.close() }
  const artifact = await openArtifact({ name: 'packed-consumer', worker: new RedDBWorker() })
  let before, scalar
  try {
    before = (await artifact.readWal()).map((bytes) => [...bytes])
    scalar = await artifact.executeScalar('SELECT 6 * 7 AS answer')
    await artifact.append([new Uint8Array([before.length + 1])])
  } finally { await artifact.close() }
  const directory = await (await navigator.storage.getDirectory()).getDirectoryHandle('reddb-browser')
  try { await directory.getFileHandle('packed-query.rdb') }
  catch (error) {
    if (!(error instanceof DOMException) || error.name !== 'NotFoundError') throw error
    const writer = await (await directory.getFileHandle('packed-query.rdb', { create: true })).createWritable()
    await writer.write(await (await fetch('/native.rdb')).arrayBuffer())
    await writer.close()
  }
  const database = await openDatabase({ name: 'packed-query', worker: new RedDBWorker() })
  let stored
  try {
    stored = await database.query('SELECT rid, name, total FROM people WHERE rid IN (2, 9007199254740993) ORDER BY total DESC')
  } finally { await database.close() }
  const session = await createDatabaseSession({ worker: new RedDBWorker() })
  let local = await session.openDatabase({ name: 'packed-local', create: true })
  let failure
  const queryLocal = async (sql: string, params?: readonly QueryParameter[]) => {
    try { return await local.query(sql, params) }
    catch (error) { throw new Error(sql + ': ' + String(error)) }
  }
  try {
    await queryLocal('CREATE TABLE IF NOT EXISTS todos (id INTEGER PRIMARY KEY, title TEXT NOT NULL, revision INTEGER DEFAULT = 0)')
    const localBefore = await queryLocal('SELECT id, title, revision FROM todos ORDER BY id')
    await queryLocal('BEGIN')
    if (!localBefore.rows.length) await queryLocal('INSERT INTO todos (id, title) VALUES ($1, $2), ($3, $4)', [1, parameterText, 2, 'Delete me'])
    const updated = await queryLocal('UPDATE todos SET revision = revision + $1 WHERE id = $2', [1, 1])
    if (updated.rows[0][0] !== 1) throw new Error('Incorrect SQL affected row count')
    await queryLocal('DELETE FROM todos WHERE id = $1', [2])
    await queryLocal('COMMIT')
    await queryLocal('BEGIN')
    await queryLocal('INSERT INTO todos (id, title) VALUES ($1, $2)', [99, 'Rollback'])
    await queryLocal('ROLLBACK')
    const created = await queryLocal('SELECT id, title, revision FROM todos ORDER BY id')
    const exact = await queryLocal('SELECT $1 AS exact FROM todos WHERE id = $2', [18446744073709551615n, 1])
    if (JSON.stringify(exact.rows) !== JSON.stringify([[{ $uint: '18446744073709551615' }]])) throw new Error('Bigint parameter lost precision')
    const released = local
    await local.close()
    local = await session.openDatabase({ name: 'packed-local' })
    try { await released.query('DELETE FROM todos'); throw new Error('Closed handle was reused') }
    catch (error) { if (!(error instanceof Error) || !('code' in error) || error.code !== 'CLOSED') throw error }
    await released.close()
    if (JSON.stringify((await local.query('SELECT id, title, revision FROM todos')).rows) !== JSON.stringify(created.rows)) throw new Error('Session did not recover committed data')
    await queryLocal('BEGIN')
    await queryLocal('UPDATE todos SET title = $1', ['must not survive close'])
    const revision = created.rows[0][2] as number
    if (revision > 1) {
      const previous = await openDatabase({ name: 'packed-backup-' + (revision - 1), worker: new RedDBWorker() })
      try {
        const saved = await previous.query('SELECT id, title, revision FROM todos')
        if (JSON.stringify(saved.rows) !== JSON.stringify([[1, parameterText, revision - 1]])) throw new Error('Restored backup did not survive browser restart')
      } finally { await previous.close() }
    }
    const backup: Uint8Array = await local.exportBackup()
    const restored = await restoreDatabase({ name: 'packed-backup-' + revision, backup, worker: new RedDBWorker() })
    try {
      const saved = await restored.query('SELECT id, title, revision FROM todos')
      if (JSON.stringify(saved.rows) !== JSON.stringify(created.rows)) throw new Error('Backup included uncommitted data')
    } finally { await restored.close() }
    return { before, scalar, stored, localBefore, created }
  } catch (error) { failure = error; throw error }
  finally { try { await local.close() } catch (error) { if (!failure) throw error } finally { await session.close() } }
})()
`)
  const tsc = resolve(packageRoot, 'node_modules/typescript/bin/tsc')
  execFileSync(process.execPath, [tsc, '--noEmit', '--strict', '--module', 'ESNext', '--moduleResolution', 'Bundler', '--target', 'ES2022', '--lib', 'ES2022,DOM', resolve(temporary, 'worker.d.ts'), resolve(temporary, 'main.ts')], { cwd: temporary, stdio: 'pipe' })
  distribution = resolve(temporary, 'dist')
  await build({ configFile: false, root: temporary, logLevel: 'warn', build: { outDir: distribution } })
  const toolchain = (await readFile(resolve(root, 'rust-toolchain.toml'), 'utf8')).match(/channel\s*=\s*"([^"]+)"/)[1]
  execFileSync('cargo', ['+' + toolchain, 'run', '--quiet', '--locked', '-p', 'reddb-io-engine', '--example', 'browser_stored_query', '--', resolve(distribution, 'native.rdb')], { cwd: root, stdio: 'inherit' })
  const assets = ['/', ...await files(distribution)].map((path) => path.startsWith('/') ? path : `/${path}`)
  assert.ok(assets.some((path) => path.endsWith('.wasm')), 'bundler must emit the WASM asset')
  await writeFile(resolve(distribution, 'offline.js'), `
const assets = ${JSON.stringify(assets)}
self.addEventListener('install', event => event.waitUntil(caches.open('packed-browser').then(cache => cache.addAll(assets))))
self.addEventListener('activate', event => event.waitUntil(self.clients.claim()))
self.addEventListener('fetch', event => event.respondWith(caches.open('packed-browser').then(async cache => await cache.match(event.request) || Response.error())))
`)
  server = createServer(async (request, response) => {
    requests++
    const url = new URL(request.url, 'http://localhost')
    const path = resolve(distribution, `.${url.pathname === '/' ? '/index.html' : url.pathname}`)
    if (!path.startsWith(`${distribution}${sep}`)) { response.writeHead(403).end(); return }
    try {
      const type = { '.html': 'text/html', '.js': 'text/javascript', '.wasm': 'application/wasm' }[extname(path)] || 'application/octet-stream'
      const contents = await readFile(path)
      response.writeHead(200, { 'Content-Type': type }).end(contents)
    } catch { response.writeHead(404).end() }
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  origin = `http://127.0.0.1:${server.address().port}`
})

after(async () => {
  if (server?.listening) await new Promise((resolve) => server.close(resolve))
  if (temporary) await rm(temporary, { recursive: true, force: true })
})

for (const [name, browser] of Object.entries({ chromium, firefox })) {
  test(`${name}: installed TS/Vite package creates, mutates, commits and recovers entirely offline`, async () => {
    const profile = resolve(temporary, `${name}-profile`)
    let context = await browser.launchPersistentContext(profile, { headless: true })
    try {
      let page = await context.newPage()
      await page.goto(origin)
      const expected = (boot) => ({ before: Array.from({ length: boot - 1 }, (_, index) => [index + 1]), scalar: { columns: ['answer'], rows: [[42]] }, stored: { columns: ['rid', 'name', 'total'], rows: [[2, 'Bia', 22], [{ $uint: '9007199254740993' }, 'Ana', 10]] }, localBefore: { columns: ['id', 'title', 'revision'], rows: boot === 1 ? [] : [[1, parameterText, boot - 1]] }, created: { columns: ['id', 'title', 'revision'], rows: [[1, parameterText, boot]] } })
      assert.deepEqual(await page.evaluate(() => window.result), expected(1))
      await page.evaluate(() => navigator.serviceWorker.register('/offline.js'))
      await page.waitForFunction(() => navigator.serviceWorker.controller)
      await context.close()
      const { port } = server.address()
      await new Promise((resolve) => server.close(resolve))
      try {
        const before = requests
        for (const boot of [2, 3]) {
          context = await browser.launchPersistentContext(profile, { headless: true, offline: true })
          page = await context.newPage()
          await page.goto(origin)
          assert.deepEqual(await page.evaluate(() => window.result), expected(boot))
          await context.close()
        }
        assert.equal(requests, before, 'offline consumer must not reach the HTTP host')
      } finally {
        server.listen(port, '127.0.0.1')
        await once(server, 'listening')
      }
    } finally { await context.close() }
  })
}

test('installed package matches the native embedded SDK across collection models, RPC and file reopen', async t => {
  const toolchain = (await readFile(resolve(root, 'rust-toolchain.toml'), 'utf8')).match(/channel\s*=\s*"([^"]+)"/)[1]
  execFileSync('cargo', ['+' + toolchain, 'build', '--locked', '-p', 'reddb-io', '--bin', 'red', '--example', 'browser_parity_fixture'], { cwd: root, stdio: 'inherit' })
  const target = JSON.parse(execFileSync('cargo', ['+' + toolchain, 'metadata', '--no-deps', '--format-version', '1'], { cwd: root, encoding: 'utf8' })).target_directory
  const suffix = process.platform === 'win32' ? '.exe' : ''
  let binary = resolve(target, 'debug/red' + suffix)
  if (process.platform === 'win32') {
    // A running Windows executable cannot be replaced by another Cargo build.
    const copy = resolve(temporary, 'red.exe')
    await copyFile(binary, copy)
    binary = copy
  }
  const fixture = resolve(distribution, 'parity.rdb')
  execFileSync(resolve(target, 'debug/examples/browser_parity_fixture' + suffix), [fixture])
  const native = resolve(temporary, 'native-parity.rdb')
  await copyFile(fixture, native)
  const expected = await exerciseEmbedded(() => connectNative('file://' + native, { binary }))
  assert.deepEqual(expected.before, expected.reopened, 'each model must survive native close and reopen')
  const catalogSource = await readFile(resolve(root, 'crates/reddb-types/src/catalog.rs'), 'utf8')
  const variants = catalogSource.match(/pub enum CollectionModel \{([\s\S]*?)\n\}/)[1]
  const models = [...variants.matchAll(/^\s*([A-Z]\w*),/gm)].map(match => match[1].toLowerCase())
  assert.deepEqual(Object.keys(expected.before).sort(), models.sort(), 'every Rust collection model needs a case')
  assert.deepEqual(expected.before, {
    table: [[2], [3], [4], [6]], document: ['GIG-LHR'], graph: [['start', 'Galeao']],
    vector: [['GIG', 0]], hll: [[2]], sketch: [{ estimate: 5 }], filter: [{ exists: true }],
    kv: 'booked', config: [['region', 'West', 2]], vault: [['ticket', 1, 'sealed_unavailable', '***']],
    mixed: [['node', 'origin', null], ['vector', null, 'destination']],
    timeseries: [['GIG-LHR', 218.5, 1704067200000000123n]], queue: 1,
    metrics: [['requests_total', 7.5, 1704067200000000000n]],
  })
  const stdio = await readFile(resolve(root, 'crates/reddb-server/src/rpc_stdio.rs'), 'utf8')
  const catalog = stdio.match(/const STDIO_METHOD_CATALOG:[\s\S]*?= &\[([\s\S]*?)\];/)[1]
  const sync = await readFile(resolve(root, 'crates/reddb-wire/src/sync.rs'), 'utf8')
  const rowV1 = sync.match(/pub const ROW_V1: &str = "([^"]+)"/)[1]
  const methods = [...catalog.matchAll(/^\s*\w+\(\s*([^,)\s]+)/gm)]
    .map(([, method]) => method === 'reddb_wire::sync::ROW_V1' ? rowV1 : JSON.parse(method))
  assert.deepEqual(expected.methods.filter(method => !method.startsWith('auth.')), methods.filter(method => method !== 'close').sort())
  assert.equal(expected.sync, 'synced')
  assert.equal(expected.get, 5)
  assert.deepEqual(expected.cursor, [4, 2, false])
  assert.equal(expected.closedCursor, 'CURSOR_NOT_FOUND')
  assert.equal(expected.metricsWrite, 'QUERY_ERROR')
  assert.equal(expected.sealedVault, 'QUERY_ERROR')
  assert.equal(expected.reveal, 'QUERY_ERROR')
  assert.equal(expected.prepared, 42)
  assert.deepEqual(expected.cache, ['present', [0, 255], null, null, 'absent'])
  await cp(resolve(temporary, 'node_modules/@reddb-io/browser/src'), resolve(distribution, 'parity-sdk'), { recursive: true })
  await copyFile(resolve(packageRoot, 'test/embedded-parity.mjs'), resolve(distribution, 'parity-scenario.js'))
  await writeFile(resolve(distribution, 'parity.html'), '<!doctype html><title>Embedded parity</title>')
  for (const [name, engine] of Object.entries({ chromium, firefox })) await t.test(name, async () => {
    const browser = await engine.launch()
    try {
      const page = await browser.newPage()
      await page.goto(origin + '/parity.html')
      const result = await page.evaluate(async () => {
        const { connect, openEmbedded } = await import('/parity-sdk/index.js')
        const { exerciseEmbedded } = await import('/parity-scenario.js')
        const backup = new Uint8Array(await (await fetch('/parity.rdb')).arrayBuffer())
        const restored = await openEmbedded({ name: 'parity', backup })
        await restored.close()
        return exerciseEmbedded(() => connect('file:///parity.rdb'))
      })
      assert.deepEqual(result, expected)
      const recovery = await page.evaluate(async () => {
        const { openEmbedded } = await import('/parity-sdk/index.js')
        const backup = new Uint8Array(await (await fetch('/parity.rdb')).arrayBuffer())
        const worker = new Worker('/parity-sdk/worker.js', { type: 'module' })
        const db = await openEmbedded({ name: 'page-crash', backup, worker })
        try {
          await db.query('CREATE TABLE crash_rows (n INTEGER)')
          await db.query('BEGIN')
          await db.query('INSERT INTO crash_rows (n) VALUES (17)')
          await db.query('COMMIT')
          await db.query('BEGIN')
          await db.query('INSERT INTO crash_rows (n) VALUES (99)')
        } finally { worker.terminate() }
        await navigator.locks.request('reddb-browser:page-crash', () => {})
        const reopened = await openEmbedded({ name: 'page-crash' })
        try {
          const recovered = await reopened.query('SELECT n FROM crash_rows ORDER BY n')
          await reopened.query('INSERT INTO crash_rows (n) VALUES (23)')
          await reopened.query('BEGIN')
          await reopened.query('INSERT INTO crash_rows (n) VALUES (99)')
          const copy = await reopened.exportBackup()
          const restored = await openEmbedded({ name: 'page-live-copy', backup: copy })
          try {
            const visible = await reopened.query('SELECT n FROM crash_rows ORDER BY n')
            await reopened.query('ROLLBACK')
            return {
              recovered: recovered.rows, visible: visible.rows,
              restored: (await restored.query('SELECT n FROM crash_rows ORDER BY n')).rows,
            }
          } finally { await restored.close() }
        } finally { await reopened.close() }
      })
      assert.deepEqual(recovery, { recovered: [[17]], visible: [[17], [23], [99]], restored: [[17], [23]] })
    } finally { await browser.close() }
  })
})
