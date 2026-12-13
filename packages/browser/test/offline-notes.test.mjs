import assert from 'node:assert/strict'
import test from 'node:test'
import { connectMemory } from '../src/portable.js'
import { prepareNotes, editNote, readNote, syncNote, resolveNote } from '../examples/offline-notes.js'
import { startCluster } from './notes-cluster.mjs'

test('two offline copies preserve conflicts, lost acknowledgements and deletions', async t => {
  const server = await connectMemory()
  t.after(() => server.close())
  await exercise(t, server, server, server)
})

const binary = process.env.REDDB_WASM_CLUSTER_BIN
test('three-node cluster serves two offline copies through separate HTTP endpoints', { skip: !binary }, async t => {
  const [server, first, second] = await startCluster(t, binary)
  await exercise(t, server, first, second)
})

async function exercise(t, server, first, second) {
  const a = await connectMemory()
  t.after(() => a.close())
  const b = await connectMemory()
  t.after(() => b.close())
  const partition = first === server ? '' : ' PARTITION BY HASH (id)'
  await server.query('CREATE TABLE notes (id TEXT PRIMARY KEY, revision TEXT NOT NULL, body TEXT)' + partition)
  await server.query("INSERT INTO notes (id, revision, body) VALUES ('one','v1','first')")
  await server.query("INSERT INTO notes (id, revision, body) VALUES ('two','v2','private')")
  for (const [device, remote] of [[a, first], [b, second]]) {
    await prepareNotes(device)
    await syncNote(device, remote, 'one')
    assert.equal(await readNote(device, 'two'), undefined)
  }
  await editNote(a, await readNote(a, 'one'), 'Alice')
  await editNote(b, await readNote(b, 'one'), 'Bob')
  const lostReply = {
    async query(sql, ...params) {
      const result = await first.query(sql, ...params)
      if (sql.startsWith('UPDATE')) throw new Error('disconnected')
      return result
    },
  }
  await assert.rejects(syncNote(a, lostReply, 'one'), /disconnected/)
  assert.equal((await syncNote(a, lostReply, 'one')).status, 'synced')
  const conflict = await syncNote(b, second, 'one')
  assert.equal(conflict.status, 'conflict')
  assert.equal(conflict.draft.body, 'Bob')
  assert.equal(conflict.server.body, 'Alice')
  assert.equal((await readNote(b, 'one')).body, 'Bob')
  await resolveNote(b, conflict, 'Alice and Bob')
  await assert.rejects(resolveNote(b, conflict, 'stale'), /local note changed/)
  await syncNote(b, second, 'one')
  await syncNote(a, first, 'one')
  const merged = await readNote(a, 'one')
  assert.equal(merged.body, 'Alice and Bob')
  await editNote(a, merged, null)
  await assert.rejects(syncNote(a, { query: async () => ({ rows: [] }) }, 'one'), /unavailable/)
  await syncNote(a, first, 'one')
  await syncNote(b, second, 'one')
  assert.equal((await readNote(b, 'one')).body, null)
}
