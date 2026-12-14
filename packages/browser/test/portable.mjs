// Run from a clean consumer of the packed release on Node.js, Bun and Deno.
import assert from 'node:assert/strict'
import { readFile } from 'node:fs/promises'
import { connectMemory } from '@reddb-io/browser/portable'
import { syncTable } from '@reddb-io/browser/sync'

const engine = new URL(import.meta.resolve('@reddb-io/browser/engine.wasm'))
const binary = await readFile(engine)
const pkg = JSON.parse(await readFile(new URL('../../package.json', engine), 'utf8'))
const module = await WebAssembly.compile(binary)

async function exercise(db) {
  try {
    assert.equal((await db.client.call('version')).version, pkg.version)
    await db.query('CREATE TABLE items (id INTEGER PRIMARY KEY, value INTEGER)')
    await db.query('INSERT INTO items (id, value) VALUES (1, $1)', 19)
    await db.transaction(tx => tx.query('INSERT INTO items (id, value) VALUES (2, $1)', 23))
    await assert.rejects(db.transaction(async tx => {
      await tx.query('INSERT INTO items (id, value) VALUES (3, 10)')
      throw new Error('abort this write')
    }), /abort this write/)
    assert.equal((await db.query('SELECT SUM(value) AS total FROM items')).rows[0].total, 42)
    assert.equal((await db.query('SELECT $1 AS n', 9007199254740993n)).rows[0].n, 9007199254740993n)
  } finally {
    await db.close()
  }
  await db.close()
  await assert.rejects(db.query('SELECT 1'), /closed/)
}

await assert.rejects(connectMemory({ memoryBudgetBytes: 0 }), { code: 'INVALID_ARGUMENT' })
await assert.rejects(connectMemory({ module: binary }), { code: 'INVALID_ARGUMENT' })
const compile = WebAssembly.compile
let attempts = 0
WebAssembly.compile = async bytes => {
  if (++attempts === 1) throw new Error('temporary compile failure')
  return compile(bytes)
}
try {
  await assert.rejects(connectMemory(), /temporary compile failure/)
  const sessions = await Promise.all([connectMemory(), connectMemory()])
  await Promise.all(sessions.map(exercise))
  await exercise(await connectMemory())
  assert.equal(attempts, 2, 'concurrent and later connections share one successful compilation')
} finally {
  WebAssembly.compile = compile
}
const supplied = await Promise.all([connectMemory({ module }), connectMemory({ module })])
const [local, remote] = supplied
const drafts = syncTable(local, { table: 'notes', drafts: 'drafts' })
await drafts.prepare()
await remote.query('CREATE TABLE notes (id TEXT PRIMARY KEY, revision TEXT NOT NULL, body TEXT)')
await remote.query("INSERT INTO notes (id, revision, body) VALUES ('one', 'v1', 'offline')")
await drafts.sync(remote, 'one')
await drafts.edit(await drafts.read('one'), 'edited')
assert.deepEqual(await drafts.pending(), ['one'])
assert.equal((await drafts.sync(remote, 'one')).status, 'synced')
assert.deepEqual(await drafts.pending(), [])
await Promise.all(supplied.map(exercise))
console.log(`RedDB ${pkg.version} passed bundled and precompiled WASM checks`)
