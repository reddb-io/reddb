// Run from a clean consumer of the packed release on Node.js, Bun and Deno.
import assert from 'node:assert/strict'
import { readFile } from 'node:fs/promises'
import { connectMemory } from '@reddb-io/browser/portable'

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
await exercise(await connectMemory())
await Promise.all([exercise(await connectMemory({ module })), exercise(await connectMemory({ module }))])
console.log(`RedDB ${pkg.version} passed bundled and precompiled WASM checks`)
