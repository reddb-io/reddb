// Integration test for the in-process addon. Needs a built `reddb.node`:
//   cd drivers/node && cargo build && cp <target>/libreddb_node.so /path/reddb.node
//   REDDB_NATIVE_ADDON=/path/reddb.node node --test test/native-engine.e2e.test.mjs
// Skips (does not fail) when no addon is available.
import assert from 'node:assert/strict'
import { mkdtemp, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import test from 'node:test'

import { connect, RedDBError } from '../src/index.js'
import { resolveNativeAddon } from '../src/native-engine.js'

const addon = resolveNativeAddon()
const opts = { skip: addon ? false : 'no reddb.node (set REDDB_NATIVE_ADDON)' }

const rows = (r) => (r.rows ?? r).map((x) => ({ ...x }))

async function checkStorageLifecycle(options) {
  const directory = await mkdtemp(path.join(tmpdir(), 'reddb-uri-lifecycle-'))
  try {
    await withEnv({ TEMP: directory, TMP: directory, TMPDIR: directory }, async () => {
      for (const uri of ['memory://', 'tmp://']) {
        const db = await connect(uri, options)
        try {
          await db.query('CREATE TABLE items (id INTEGER PRIMARY KEY)')
          await db.query('BEGIN')
          await db.query('INSERT INTO items (id) VALUES (1)')
          await db.query('COMMIT')
          await db.query('BEGIN')
          await db.query('INSERT INTO items (id) VALUES (2)')
          await db.query('ROLLBACK')
          assert.deepEqual(rows(await db.query('SELECT id FROM items')).map(row => row.id), [1])

          const entries = await readdir(directory)
          if (uri === 'memory://') {
            assert.deepEqual(entries, [])
          } else {
            const databases = entries.filter(name => name.startsWith('reddb-ephemeral-'))
            assert.equal(databases.length, 1)
            assert.ok((await readdir(path.join(directory, databases[0]))).includes('db.rdb'))
          }
        } finally { await db.close() }
        const entriesAfterClose = await readdir(directory)
        if (uri === 'memory://') assert.deepEqual(entriesAfterClose, [])
        else assert.ok(!entriesAfterClose.some(name => name.startsWith('reddb-ephemeral-')))
      }
    })
  } finally { await rm(directory, { recursive: true, force: true }) }
}

test('native RAM and temporary connections have distinct file lifecycles', opts, () =>
  checkStorageLifecycle())

const binary = process.env.REDDB_BINARY_PATH
test('stdio RAM and temporary connections have distinct file lifecycles',
  { skip: binary ? false : 'no red binary (set REDDB_BINARY_PATH)' }, () =>
    checkStorageLifecycle({ binary }))

test('memory:// rejects writes over its configured memory budget', opts, async () => {
  await withEnv({ REDDB_MEMORY_BUDGET: '2MiB' }, async () => {
    const db = await connect('memory://')
    try {
      await db.query('CREATE TABLE budgeted (id INTEGER PRIMARY KEY, payload TEXT)')
      await assert.rejects(
        db.query('INSERT INTO budgeted (id, payload) VALUES ($1, $2)', 1, 'x'.repeat(3 * 1024 * 1024)),
        /over budget/,
      )
      assert.deepEqual(rows(await db.query('SELECT id FROM budgeted')), [])
    } finally { await db.close() }
  })
})

test('memory:// round-trips through the addon, no subprocess', opts, async () => {
  const db = await connect('memory://')
  try {
    await db.query('CREATE TABLE t (id INTEGER, name TEXT)')
    await db.query('INSERT INTO t (id, name) VALUES ($1, $2)', 1, 'a')
    await db.query('INSERT INTO t (id, name) VALUES ($1, $2)', [2, 'b'])
    const r = await db.query('SELECT id, name FROM t ORDER BY id')
    assert.deepEqual(rows(r).map((x) => [x.id, x.name]), [[1, 'a'], [2, 'b']])
  } finally {
    await db.close()
  }
})

test('a failing statement rejects with a RedDBError and the engine stays usable', opts, async () => {
  const db = await connect('memory://')
  try {
    await assert.rejects(db.query('SELEKT nonsense'), (e) => e instanceof RedDBError && typeof e.code === 'string')
    const r = await db.query('SELECT 1 AS one')
    assert.equal(rows(r)[0].one, 1)
  } finally {
    await db.close()
  }
})

test('transactions commit on success and roll back on error', opts, async () => {
  const db = await connect('memory://')
  try {
    await db.query('CREATE TABLE tx (id INTEGER)')
    await db.transaction(async (tx) => {
      await tx.query('INSERT INTO tx (id) VALUES (1)')
    })
    await assert.rejects(
      db.transaction(async (tx) => {
        await tx.query('INSERT INTO tx (id) VALUES (2)')
        throw new Error('boom')
      }),
      /boom/,
    )
    const r = await db.query('SELECT id FROM tx ORDER BY id')
    assert.deepEqual(rows(r).map((x) => x.id), [1])
  } finally {
    await db.close()
  }
})

test('un-awaited requests are applied in call order', opts, async () => {
  const db = await connect('memory://')
  try {
    await db.query('CREATE TABLE ord (n INTEGER)')
    const pending = []
    for (let n = 1; n <= 25; n++) pending.push(db.query(`INSERT INTO ord (n) VALUES (${n})`))
    pending.push(db.query('SELECT n FROM ord ORDER BY n'))
    const results = await Promise.all(pending)
    const last = rows(results.at(-1)).map((x) => x.n)
    assert.deepEqual(last, Array.from({ length: 25 }, (_, i) => i + 1), 'the select saw every earlier insert')
  } finally {
    await db.close()
  }
})

test('file:// persists across close/open and holds the single-writer lock', opts, async () => {
  const dir = await mkdtemp(path.join(tmpdir(), 'reddb-native-'))
  const file = path.join(dir, 'data.rdb')
  try {
    const first = await connect(`file://${file}`)
    await first.query('CREATE TABLE p (id INTEGER, v TEXT)')
    await first.query("INSERT INTO p (id, v) VALUES (7, 'persisted')")
    await assert.rejects(connect(`file://${file}`), /open|lock|writer/i, 'second writer must be refused')
    await first.close()
    await first.close() // idempotent

    const second = await connect(`file://${file}`)
    const r = await second.query('SELECT v FROM p WHERE id = 7')
    assert.equal(rows(r)[0].v, 'persisted')
    await second.close()
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

/** `file:///C:/x` and `file://C:/x` on Windows; `file:///tmp/x` elsewhere. */
async function checkFileUriForms(options) {
  const dir = await mkdtemp(path.join(tmpdir(), 'reddb-file-uri-'))
  const file = path.join(dir, 'data.rdb').replaceAll('\\', '/')
  try {
    const first = await connect(`file:///${file.replace(/^\//, '')}`, options)
    try {
      await first.query('CREATE TABLE p (id INTEGER, v TEXT)')
      await first.query("INSERT INTO p (id, v) VALUES (7, 'persisted')")
    } finally { await first.close() }

    const second = await connect(`file://${file}`, options)
    try {
      assert.equal(rows(await second.query('SELECT v FROM p WHERE id = 7'))[0].v, 'persisted')
    } finally { await second.close() }
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
}

test('native file URI forms open the same database', opts, () => checkFileUriForms())

test('stdio file URI forms open the same database',
  { skip: binary ? false : 'no red binary (set REDDB_BINARY_PATH)' }, () =>
    checkFileUriForms({ binary }))

/** Run `fn` with env vars set, restoring them afterwards. */
async function withEnv(vars, fn) {
  const saved = {}
  for (const k of Object.keys(vars)) saved[k] = process.env[k]
  Object.assign(process.env, vars)
  try {
    return await fn()
  } finally {
    for (const [k, v] of Object.entries(saved)) {
      if (v === undefined) delete process.env[k]
      else process.env[k] = v
    }
  }
}

test('file:// honours REDDB_STORAGE_PROFILE like `red rpc --stdio --path` did', opts, async () => {
  const dir = await mkdtemp(path.join(tmpdir(), 'reddb-native-env-'))
  try {
    // An invalid profile fails the open, as it does for the CLI, instead of being ignored.
    await withEnv({ REDDB_STORAGE_PROFILE: 'definitely-not-a-profile' }, async () => {
      await assert.rejects(connect(`file://${path.join(dir, 'bad.rdb')}`), /storage profile.*not recognised/i)
    })
    // A valid one is accepted and the database works.
    await withEnv({ REDDB_STORAGE_PROFILE: 'embedded' }, async () => {
      const db = await connect(`file://${path.join(dir, 'ok.rdb')}`)
      try {
        await db.query('CREATE TABLE e (id INTEGER)')
        await db.query('INSERT INTO e (id) VALUES (1)')
        assert.equal(rows(await db.query('SELECT id FROM e')).length, 1)
      } finally {
        await db.close()
      }
    })
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('memory:// ignores the storage-profile environment', opts, async () => {
  await withEnv({ REDDB_STORAGE_PROFILE: 'definitely-not-a-profile' }, async () => {
    const db = await connect('memory://')
    try {
      assert.equal(rows(await db.query('SELECT 1 AS one'))[0].one, 1)
    } finally {
      await db.close()
    }
  })
})

test('calls after close reject with CLIENT_CLOSED', opts, async () => {
  const db = await connect('memory://')
  await db.close()
  await assert.rejects(db.query('SELECT 1'), (e) => e.code === 'CLIENT_CLOSED')
})
