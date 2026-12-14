import assert from 'node:assert/strict'
import test from 'node:test'
import { connectMemory } from '../src/portable.js'
import { syncTable } from '../src/sync.js'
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
  const notes = syncTable(a, { table: 'notes', drafts: 'note_drafts' })
  const unchanged = {
    async query(...args) {
      const result = await first.query(...args)
      assert.equal(result.rows[0].body, null, 'skip transferring an unchanged body')
      return result
    },
  }
  await notes.sync(unchanged, 'one')
  assert.equal((await notes.read('one')).body, 'first')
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
  assert.deepEqual(await notes.pending(), ['one'])
  assert.equal((await syncNote(a, lostReply, 'one')).status, 'synced')
  assert.deepEqual(await notes.pending(), [])
  const conflict = await syncNote(b, second, 'one')
  assert.equal(conflict.status, 'conflict')
  assert.equal(conflict.draft.body, 'Bob')
  assert.equal(conflict.server.body, 'Alice')
  assert.equal((await readNote(b, 'one')).body, 'Bob')
  await resolveNote(b, conflict, 'Alice and Bob')
  await assert.rejects(resolveNote(b, conflict, 'stale'), /local row changed/)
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

test('unexpected or unavailable rows and late replies preserve pending edits', async t => {
  const db = await connectMemory()
  t.after(() => db.close())
  const notes = syncTable(db, { table: 'notes', drafts: 'note_drafts' })
  await notes.prepare()
  const row = { id: 'one', revision: 'v1', body: 'original' }
  const reply = (...rows) => ({ query: async () => ({ rows }) })
  await notes.sync(reply(row), 'one')
  await notes.edit(await notes.read('one'), 'local')
  const draft = await notes.read('one')
  await db.query('BEGIN')
  try {
    await assert.rejects(notes.sync(reply(row), 'one'), /autocommit/)
  } finally {
    await db.query('ROLLBACK')
  }
  for (const remote of [
    reply(), reply(row, row), reply({ ...row, id: 'two' }), reply({ id: 'one', revision: 'v2' }),
    { query: async () => { throw new Error('access revoked') } },
  ]) {
    await assert.rejects(notes.sync(remote, 'one'))
    assert.deepEqual(await notes.read('one'), draft)
  }
  await assert.rejects(notes.sync(reply(row), 'one'), /not confirmed/)
  const collision = await notes.sync(reply({ ...row, revision: draft.revision }), 'one')
  assert.equal(collision.status, 'conflict')
  await assert.rejects(notes.sync({
    async query() {
      await notes.edit(draft, 'newer')
      return { rows: [{ ...row, revision: draft.revision, body: draft.body }] }
    },
  }, 'one'), /local row changed/)
  assert.equal((await notes.read('one')).body, 'newer')
  assert.deepEqual(await notes.pending(), ['one'])
  assert.deepEqual(await notes.pending('one'), [])
})

test('reject invalid table names at both the SDK and native boundary', async t => {
  const db = await connectMemory()
  t.after(() => db.close())
  for (const drafts of ['bad;name', 'schema.table', 'a'.repeat(64)]) {
    assert.throws(() => syncTable(db, { table: 'notes', drafts }), /table name/)
    await assert.rejects(db.client.call('sync.row.v1', { drafts }), { code: 'INVALID_PARAMS' })
  }
})
