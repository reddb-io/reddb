// Line-delimited SQLLogicTest connection. EOF closes the database and its ephemeral browser profile.
import { once } from 'node:events'
import { readFile } from 'node:fs/promises'
import { createServer } from 'node:http'
import { createInterface } from 'node:readline'
import { chromium, firefox, webkit } from 'playwright'

const name = process.env.REDDB_CONFORMANCE_BROWSER || 'chromium'
const storage = process.env.REDDB_CONFORMANCE_STORAGE || 'opfs'
if (!['opfs', 'memory'].includes(storage)) throw new Error('Expected opfs or memory for REDDB_CONFORMANCE_STORAGE')
const browser = await ({ chromium, firefox, webkit }[name]).launch()
const assets = new Map(['index.js', 'protocol.js', 'worker.js', 'wasm/reddb_wasm.js', 'wasm/embedded-host.js', 'wasm/embedded-driver.js', 'wasm/reddb_ffi.wasm']
  .map(path => ['/' + path, new URL('../src/' + path, import.meta.url)]))
const server = createServer(async (request, response) => {
  if (request.url === '/') return response.writeHead(200, { 'Content-Type': 'text/html' }).end('<title>RedDB conformance</title>')
  const file = assets.get(request.url)
  if (!file) return response.writeHead(404).end()
  try {
    const content = await readFile(file)
    response.writeHead(200, { 'Content-Type': file.pathname.endsWith('.wasm') ? 'application/wasm' : 'text/javascript' }).end(content)
  } catch { response.writeHead(404).end() }
})
try {
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  const page = await browser.newPage()
  page.on('console', message => {
    if (message.type() === 'error') process.stderr.write(message.text() + '\n')
  })
  await page.goto('http://127.0.0.1:' + server.address().port)
  const db = await page.evaluateHandle(async storage => {
    const { openEmbedded } = await import('/index.js')
    return storage === 'memory' ? openEmbedded() : openEmbedded({ name: 'corpus', create: true })
  }, storage)
  try {
    for await (const line of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
      const result = await db.evaluate(async (db, sql) => {
        try { return await db.query(sql) }
        catch (error) { return { error: error.message } }
      }, JSON.parse(line))
      process.stdout.write(JSON.stringify(result) + '\n')
    }
  } finally { await db.evaluate(db => db.close()) }
} finally {
  await browser.close()
  server.close()
}
