// B-639: basic calls of the JavaScript client on one server without a cluster.
import { spawn } from 'node:child_process'; import { mkdtempSync, rmSync } from 'node:fs'; import { tmpdir } from 'node:os'; import path from 'node:path'; import { pathToFileURL } from 'node:url'
const [red, src, label] = process.argv.slice(2); const { connect } = await import(pathToFileURL(path.join(src, 'index.js')))
const dir = mkdtempSync(path.join(process.env.TMPDIR || '/tmp', 'b639-')); const b = 24000 + process.pid % 9000; const [h, g, w] = [b, b + 1, b + 2]
const p = spawn(red, ['server', '--no-auth', '--path', path.join(dir, 'd.rdb'), '--http-bind', `127.0.0.1:${h}`, '--grpc-bind', `127.0.0.1:${g}`, '--wire-bind', `127.0.0.1:${w}`], { stdio: 'ignore' })
const sql = async q => (await fetch(`http://127.0.0.1:${h}/query`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ query: q }) })).json()
for (let i = 0; i < 100; i++) { try { await sql('SELECT 1'); break } catch { await new Promise(r => setTimeout(r, 200)) } }
const real = globalThis.fetch; let sent = ''; globalThis.fetch = async (u, o) => { if (String(u).includes('/collections/')) sent = `${o?.method} ${new URL(u).pathname} ${String(o?.body).slice(0, 160)}`; return real(u, o) }
let n = 0
for (const [kind, url] of [['HTTP', `http://127.0.0.1:${h}`], ['gRPC', `grpc://127.0.0.1:${g}`], ['RedWire', `red://127.0.0.1:${w}`]]) {
  const db = await connect(url)
  for (const made of [true, false]) for (const [name, count, call] of [['insert', 1, t => db.insert(t, { id: 1, v: 'x' })], ['bulkInsert', 3, t => db.bulkInsert(t, [1, 2, 3].map(id => ({ id, v: 'x' })))]]) {
    const t = `t${n++}`; if (made) await sql(`CREATE TABLE ${t} (id INTEGER, v TEXT)`); sent = ''
    let said; try { said = 'ok ' + JSON.stringify(await call(t)).slice(0, 80) } catch (e) { said = 'ERROR ' + e.message }
    const rows = (await sql(`SELECT id, v FROM ${t}`)).result?.records?.map(r => r.values.id).length ?? 0
    console.log(`${label} ${kind} ${name}${made ? '' : ', no CREATE'}: ${rows === count ? 'RIGHT' : 'WRONG'} ${rows}/${count} | ${said}${rows === count ? '' : ' | ' + sent}`)
  }
}
p.kill(); setTimeout(() => process.exit(0), 1000)
