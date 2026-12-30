import assert from 'node:assert/strict'
import { mkdtemp, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import test from 'node:test'

import { connect, RedDB, RedDBError } from '../src/index.js'
import {
  classifySql,
  NativeRpcClient,
  resolveNativeAddon,
  toRedDBError,
} from '../src/native-engine.js'

const addon = resolveNativeAddon()
const nativeOpts = { skip: addon ? false : 'no reddb.node (set REDDB_NATIVE_ADDON)' }

test('classifySql identifies read-only, write, session-scoped, ASK, and multi-statement SQL', () => {
  assert.deepEqual(classifySql('  SELECT * FROM users WHERE id = $1 '), {
    keyword: 'SELECT',
    isAsk: false,
    isSessionScoped: false,
    isReadOnly: true,
  })
  assert.deepEqual(classifySql('-- leading comment\n/* block */ SHOW COLLECTIONS;'), {
    keyword: 'SHOW',
    isAsk: false,
    isSessionScoped: false,
    isReadOnly: true,
  })
  assert.equal(classifySql('EXPLAIN SELECT * FROM users').isReadOnly, true)
  assert.equal(classifySql('EXPLAIN ANALYZE INSERT INTO users VALUES (1)').isReadOnly, false)
  assert.equal(classifySql("SELECT 'a;b' AS s").isReadOnly, true)
  assert.equal(classifySql("SELECT 'a;b' AS s").isSessionScoped, false)

  const multi = classifySql('SELECT 1; BEGIN')
  assert.equal(multi.isSessionScoped, true)
  assert.equal(multi.isReadOnly, false)

  for (const stmt of ['BEGIN', 'START TRANSACTION', 'COMMIT', 'ROLLBACK', 'SAVEPOINT s1', 'SET x = 1']) {
    const info = classifySql(stmt)
    assert.equal(info.isSessionScoped, true, stmt)
    assert.equal(info.isReadOnly, false, stmt)
  }

  assert.equal(classifySql("  /* hi */ ASK 'how many rows?'").isAsk, true)
  assert.equal(classifySql('INSERT INTO t (id) VALUES ($1)').isReadOnly, false)
})

test('toRedDBError unwraps REDDB_ERR:<CODE>:<message> tags cleanly', () => {
  const unwrapped = toRedDBError(new Error('REDDB_ERR:INVALID_PARAMS:expected 1 param, got 2'))
  assert.ok(unwrapped instanceof RedDBError)
  assert.equal(unwrapped.code, 'INVALID_PARAMS')
  assert.equal(unwrapped.message, 'expected 1 param, got 2')

  const passthrough = new RedDBError('CUSTOM', 'keep me', { detail: 1 })
  assert.equal(toRedDBError(passthrough), passthrough)

  const fallback = toRedDBError(new Error('plain failure'))
  assert.ok(fallback instanceof RedDBError)
  assert.equal(fallback.code, 'QUERY_ERROR')
  assert.equal(fallback.message, 'plain failure')
})

function fakeDirectEngine() {
  let inFlight = 0
  let maxInFlight = 0
  let txOpen = false
  let closed = 0
  const events = []
  let nextStmtId = 1
  const preparedSql = new Map()

  return {
    events,
    get maxInFlight() {
      return maxInFlight
    },
    get closed() {
      return closed
    },
    inTransaction() {
      return txOpen
    },
    async queryDirect(sql, params) {
      events.push({ op: 'direct:start', sql, params })
      inFlight++
      if (inFlight > maxInFlight) maxInFlight = inFlight
      try {
        const delayMs = sql.startsWith('SELECT') ? 15 : 10
        await new Promise((r) => setTimeout(r, delayMs))
        const upper = sql.trim().toUpperCase()
        if (upper === 'BEGIN') txOpen = true
        if (upper === 'COMMIT' || upper === 'ROLLBACK') txOpen = false
        events.push({ op: 'direct:end', sql })
        return { statement: 'select', affected: 0, columns: ['sql'], rows: [{ sql, params }] }
      } finally {
        inFlight--
      }
    },
    queryDirectSync(sql, params) {
      events.push({ op: 'sync', sql, params })
      const upper = sql.trim().toUpperCase()
      if (upper === 'BEGIN') txOpen = true
      if (upper === 'COMMIT' || upper === 'ROLLBACK') txOpen = false
      return { statement: 'select', affected: 0, columns: ['ok'], rows: [{ ok: true, params }] }
    },
    prepare(sql) {
      const id = nextStmtId++
      preparedSql.set(id, sql)
      return id
    },
    async executePrepared(stmtId, params) {
      const sql = preparedSql.get(stmtId)
      if (!sql) throw new Error(`REDDB_ERR:INVALID_PARAMS:unknown prepared statement ${stmtId}`)
      return this.queryDirect(sql, params)
    },
    executePreparedSync(stmtId, params) {
      const sql = preparedSql.get(stmtId)
      if (!sql) throw new Error(`REDDB_ERR:INVALID_PARAMS:unknown prepared statement ${stmtId}`)
      return this.queryDirectSync(sql, params)
    },
    releasePrepared(stmtId) {
      return preparedSql.delete(stmtId)
    },
    async call(line) {
      const req = JSON.parse(line)
      events.push({ op: 'rpc', method: req.method, params: req.params })
      await new Promise((r) => setTimeout(r, 5))
      if (req.method === 'query' && req.params?.sql?.startsWith('ASK')) {
        return JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { answer: 'from-rpc' } })
      }
      return JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: req.method } })
    },
    close() {
      closed++
    },
  }
}

test('NativeRpcClient executes non-transactional Promise.all reads concurrently', async () => {
  const engine = fakeDirectEngine()
  const db = new RedDB(new NativeRpcClient(engine), { transport: 'embedded' })

  const results = await Promise.all(
    Array.from({ length: 8 }, (_, i) => db.query('SELECT * FROM items WHERE id = $1', i + 1)),
  )
  assert.equal(results.length, 8)
  assert.ok(
    engine.maxInFlight >= 4,
    `expected concurrent read overlap >= 4, saw maxInFlight=${engine.maxInFlight}`,
  )
})

test('NativeRpcClient orders writes around reads while still fanning out reads after a write', async () => {
  const engine = fakeDirectEngine()
  const db = new RedDB(new NativeRpcClient(engine), { transport: 'embedded' })

  const r1 = db.query('SELECT 1')
  const w1 = db.query('INSERT INTO t VALUES (1)')
  const r2 = db.query('SELECT 2')
  const r3 = db.query('SELECT 3')
  await Promise.all([r1, w1, r2, r3])

  const r1End = engine.events.findIndex((e) => e.op === 'direct:end' && e.sql === 'SELECT 1')
  const w1Start = engine.events.findIndex((e) => e.op === 'direct:start' && e.sql === 'INSERT INTO t VALUES (1)')
  const w1End = engine.events.findIndex((e) => e.op === 'direct:end' && e.sql === 'INSERT INTO t VALUES (1)')
  const r2Start = engine.events.findIndex((e) => e.op === 'direct:start' && e.sql === 'SELECT 2')
  const r3Start = engine.events.findIndex((e) => e.op === 'direct:start' && e.sql === 'SELECT 3')
  const r2End = engine.events.findIndex((e) => e.op === 'direct:end' && e.sql === 'SELECT 2')

  assert.ok(r1End < w1Start, 'in-flight read finishes before queued write starts')
  assert.ok(w1End < r2Start && w1End < r3Start, 'subsequent reads wait for write completion')
  assert.ok(r3Start < r2End, 'subsequent reads fan out concurrently after write completes')
})

test('NativeRpcClient serializes SELECTs inside a transaction and restores concurrency after COMMIT', async () => {
  const engine = fakeDirectEngine()
  const db = new RedDB(new NativeRpcClient(engine), { transport: 'embedded' })

  await db.transaction(async (tx) => {
    const startMax = engine.maxInFlight
    await Promise.all([tx.query('SELECT 1'), tx.query('SELECT 2'), tx.query('SELECT 3')])
    assert.equal(engine.maxInFlight, Math.max(startMax, 1))
  })

  await Promise.all([db.query('SELECT 1'), db.query('SELECT 2'), db.query('SELECT 3'), db.query('SELECT 4')])
  assert.ok(engine.maxInFlight >= 4, `expected concurrency restored, saw ${engine.maxInFlight}`)
})

test('RedDB routes non-ASK queries to direct path and keeps ASK on JSON-RPC', async () => {
  const engine = fakeDirectEngine()
  const db = new RedDB(new NativeRpcClient(engine), { transport: 'embedded' })

  await db.query('SELECT 1')
  const ask = await db.query("ASK 'status'")
  assert.deepEqual(ask, { answer: 'from-rpc' })
  assert.ok(engine.events.some((e) => e.op === 'direct:start' && e.sql === 'SELECT 1'))
  assert.ok(engine.events.some((e) => e.op === 'rpc' && e.method === 'query'))
})

test('RedDB.querySync and prepare work on native clients and reject on stdio-only clients', () => {
  const engine = fakeDirectEngine()
  const db = new RedDB(new NativeRpcClient(engine), { transport: 'embedded' })

  const syncRes = db.querySync('SELECT $1', 42)
  assert.deepEqual(syncRes.rows[0].params, [42])

  const stmt = db.prepare('SELECT $1')
  assert.deepEqual(stmt.executeSync(7).rows[0].params, [7])
  assert.equal(stmt.close(), true)
  assert.throws(() => stmt.executeSync(7), (err) => err instanceof RedDBError && err.code === 'INVALID_ARGUMENT')

  const rpcOnlyDb = new RedDB({ call: async () => ({}), close: async () => {} })
  assert.throws(
    () => rpcOnlyDb.querySync('SELECT 1'),
    (err) => err instanceof RedDBError && err.code === 'UNSUPPORTED_TRANSPORT',
  )
  assert.throws(
    () => rpcOnlyDb.prepare('SELECT 1'),
    (err) => err instanceof RedDBError && err.code === 'UNSUPPORTED_TRANSPORT',
  )
})

test('NativeRpcClient close drains active reads and rejects subsequent direct & sync queries', async () => {
  const engine = fakeDirectEngine()
  const client = new NativeRpcClient(engine)
  const db = new RedDB(client, { transport: 'embedded' })

  const readPromise = db.query('SELECT 1')
  const closePromise = Promise.all([db.close(), db.close()])

  await assert.rejects(db.query('SELECT 2'), (err) => err instanceof RedDBError && err.code === 'CLIENT_CLOSED')
  assert.throws(() => db.querySync('SELECT 2'), (err) => err instanceof RedDBError && err.code === 'CLIENT_CLOSED')

  await readPromise
  await closePromise
  assert.equal(engine.closed, 1)
  const readEnd = engine.events.findIndex((e) => e.op === 'direct:end' && e.sql === 'SELECT 1')
  const closeRpc = engine.events.findIndex((e) => e.op === 'rpc' && e.method === 'close')
  assert.ok(readEnd < closeRpc, 'close RPC waited for in-flight direct read to drain')
})

function normalizeLegacyRpc(value) {
  if (Array.isArray(value)) return value.map(normalizeLegacyRpc)
  if (value && typeof value === 'object') {
    const keys = Object.keys(value)
    if (keys.length === 1) {
      if (typeof value.$bytes === 'string') {
        const buf = Buffer.from(value.$bytes, 'base64')
        return new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength)
      }
      if (typeof value.$uuid === 'string') return value.$uuid
      if (typeof value.$float === 'string') {
        if (value.$float === 'NaN') return Number.NaN
        if (value.$float === 'Infinity' || value.$float === '+Infinity') return Infinity
        if (value.$float === '-Infinity') return -Infinity
      }
      if (typeof value.$int === 'string' || typeof value.$uint === 'string') {
        return BigInt(value.$int ?? value.$uint)
      }
      if (typeof value.$decimal === 'string') return value.$decimal
      if (typeof value.$ts === 'string' || typeof value.$ts === 'number') {
        const raw = typeof value.$ts === 'string' ? BigInt(value.$ts) : BigInt(Math.trunc(value.$ts))
        return new Date(Number(raw / 1_000_000n))
      }
    }
    const out = {}
    for (const [k, v] of Object.entries(value)) out[k] = normalizeLegacyRpc(v)
    return out
  }
  return value
}

async function legacyRpcQuery(db, sql, rpcParams) {
  const payload = rpcParams == null ? { sql } : { sql, params: rpcParams }
  const raw = await db.client.call('query', payload)
  return normalizeLegacyRpc(raw)
}

test('100% parity between queryDirect, queryDirectSync, prepared, and legacy JSON-RPC across all types', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    await db.query(`
      CREATE TABLE all_types (
        id INTEGER PRIMARY KEY,
        null_col TEXT,
        int_small INTEGER,
        int_big BIGINT,
        uint_big BIGINT,
        flt_fin FLOAT,
        flt_nan FLOAT,
        flt_inf FLOAT,
        flt_ninf FLOAT,
        flag BOOLEAN,
        label TEXT,
        bin BLOB,
        bin_empty BLOB,
        seen_at TIMESTAMP,
        pre_epoch TIMESTAMP,
        ident UUID,
        body JSON
      )
    `)

    const seenAt = new Date('2024-01-02T03:04:05.006Z')
    const preEpoch = new Date('1969-12-31T23:59:59.000Z')
    const uuid = '00112233-4455-6677-8899-aabbccddeeff'
    const bigSigned = 9007199254740993n // > MAX_SAFE_INTEGER, fits i64
    const negBigSigned = -9007199254740995n
    const blob = Buffer.from([0xde, 0xad, 0xbe, 0xef])
    const jsonBody = { z: [1, true, null, 'ok', { nested: 3.5 }], a: null }

    const insRes = await db.query(
      `INSERT INTO all_types (
        id, null_col, int_small, int_big, uint_big,
        flt_fin, flt_nan, flt_inf, flt_ninf,
        flag, label, bin, bin_empty, seen_at, pre_epoch, ident, body
      ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)`,
      [
        1,
        null,
        42,
        bigSigned,
        negBigSigned,
        3.25,
        Number.NaN,
        Number.POSITIVE_INFINITY,
        Number.NEGATIVE_INFINITY,
        true,
        'héllo 🚀',
        blob,
        new Uint8Array(0),
        seenAt,
        preEpoch,
        uuid,
        jsonBody,
      ],
    )
    assert.equal(insRes.affected, 1)

    const selectSql = 'SELECT * FROM all_types WHERE id = $1'
    const legacy = await legacyRpcQuery(db, selectSql, [1])
    const directAsync = await db.query(selectSql, 1)
    const directSync = db.querySync(selectSql, 1)
    const stmt = db.prepare(selectSql)
    const prepAsync = await stmt.execute(1)
    const prepSync = stmt.executeSync(1)
    stmt.close()

    for (const [label, actual] of [
      ['queryDirect', directAsync],
      ['queryDirectSync', directSync],
      ['executePrepared', prepAsync],
      ['executePreparedSync', prepSync],
    ]) {
      assert.equal(actual.statement, legacy.statement, `${label}: statement`)
      assert.equal(actual.affected, legacy.affected, `${label}: affected`)
      assert.deepEqual(actual.columns, legacy.columns, `${label}: columns`)
      assert.deepEqual(Object.keys(actual.rows[0]), Object.keys(legacy.rows[0]), `${label}: key order`)
      assert.deepEqual(actual.rows, legacy.rows, `${label}: full row deepEqual parity`)

      const row = actual.rows[0]
      assert.equal(row.null_col, null)
      assert.equal(row.int_small, 42)
      assert.equal(row.int_big, bigSigned)
      assert.equal(row.uint_big, negBigSigned)
      assert.equal(row.flt_fin, 3.25)
      assert.ok(Number.isNaN(row.flt_nan), `${label}: NaN`)
      assert.equal(row.flt_inf, Number.POSITIVE_INFINITY)
      assert.equal(row.flt_ninf, Number.NEGATIVE_INFINITY)
      assert.equal(row.flag, true)
      assert.equal(row.label, 'héllo 🚀')
      assert.ok(row.bin instanceof Uint8Array, `${label}: Uint8Array`)
      assert.deepEqual(Array.from(row.bin), [0xde, 0xad, 0xbe, 0xef])
      assert.ok(row.bin_empty instanceof Uint8Array)
      assert.equal(row.bin_empty.length, 0)
      assert.ok(row.seen_at instanceof Date, `${label}: Date`)
      assert.equal(row.seen_at.toISOString(), seenAt.toISOString())
      assert.ok(row.pre_epoch instanceof Date)
      assert.equal(row.pre_epoch.toISOString(), preEpoch.toISOString())
      assert.equal(row.ident, uuid)
      assert.deepEqual(row.body, { a: null, z: [1, true, null, 'ok', { nested: 3.5 }] })
    }

    const emptyLegacy = await legacyRpcQuery(db, selectSql, [999])
    const emptyDirect = await db.query(selectSql, 999)
    const emptySync = db.querySync(selectSql, 999)
    assert.deepEqual(emptyDirect, emptyLegacy)
    assert.deepEqual(emptySync, emptyLegacy)

    await db.query("INSERT INTO vecs VECTOR (dense, content) VALUES ($1, $2)", [
      [1.0, 0.0],
      'alpha',
    ])
    await db.query("INSERT INTO vecs VECTOR (dense, content) VALUES ($1, $2)", [
      new Float32Array([0.0, 1.0]),
      'beta',
    ])
    const vRes1 = await db.query('SEARCH SIMILAR $1 COLLECTION vecs LIMIT 1', [
      new Float64Array([1.0, 0.0]),
    ])
    assert.equal(vRes1.rows.length, 1)
    assert.equal(vRes1.rows[0].score, 1)

    const bigU64 = 9223372036854775808n
    const u64Legacy = await legacyRpcQuery(db, 'SELECT $1 AS u', [{ $uint: bigU64.toString() }])
    const u64Direct = await db.query('SELECT $1 AS u', bigU64)
    const u64Sync = db.querySync('SELECT $1 AS u', bigU64)
    assert.deepEqual(u64Direct, u64Legacy)
    assert.deepEqual(u64Sync, u64Legacy)
    assert.equal(u64Direct.rows[0].u, bigU64)
  } finally {
    await db.close()
  }
})

test('concurrent Promise.all direct reads execute cleanly against shared Arc<RedDBRuntime>', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    db.querySync('CREATE TABLE conc (id INTEGER PRIMARY KEY, name TEXT, score INTEGER)')
    const insertStmt = db.prepare('INSERT INTO conc (id, name, score) VALUES ($1, $2, $3)')
    for (let i = 1; i <= 200; i++) {
      insertStmt.executeSync(i, `user-${i}`, i * 10)
    }
    insertStmt.close()

    const sql = 'SELECT id, name, score FROM conc WHERE id = $1'
    const first = await db.query(sql, 1)
    assert.equal(first.rows[0].name, 'user-1')

    const results = await Promise.all(
      Array.from({ length: 200 }, (_, idx) => db.query(sql, idx + 1)),
    )
    assert.equal(results.length, 200)
    for (let i = 0; i < 200; i++) {
      assert.equal(results[i].rows.length, 1)
      assert.equal(results[i].rows[0].id, i + 1)
      assert.equal(results[i].rows[0].name, `user-${i + 1}`)
      assert.equal(results[i].rows[0].score, (i + 1) * 10)
    }
  } finally {
    await db.close()
  }
})

test('transaction isolation across queryDirect, querySync, tx(), and insert()', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    await db.query('CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER)')

    await db.transaction(async (tx) => {
      await tx.query('INSERT INTO ledger (id, amount) VALUES ($1, $2)', 1, 100)
      tx.querySync('INSERT INTO ledger (id, amount) VALUES ($1, $2)', 2, 200)
      const mid = await tx.query('SELECT id, amount FROM ledger ORDER BY id')
      assert.deepEqual(mid.rows.map((r) => [r.id, r.amount]), [[1, 100], [2, 200]])
    })

    await assert.rejects(
      db.transaction(async (tx) => {
        await tx.query('INSERT INTO ledger (id, amount) VALUES ($1, $2)', 3, 999)
        throw new Error('abort-tx')
      }),
      /abort-tx/,
    )

    const tx = db.tx()
    await tx.begin()
    await db.query('INSERT INTO ledger (id, amount) VALUES ($1, $2)', 4, 400)
    await db.query('SAVEPOINT sp1')
    await db.query('INSERT INTO ledger (id, amount) VALUES ($1, $2)', 5, 500)
    await db.query('ROLLBACK TO sp1')
    await tx.commit()

    const [r1, r2, r3, r4, r5] = await Promise.all([
      db.query('SELECT amount FROM ledger WHERE id = $1', 1),
      db.query('SELECT amount FROM ledger WHERE id = $1', 2),
      db.query('SELECT amount FROM ledger WHERE id = $1', 3),
      db.query('SELECT amount FROM ledger WHERE id = $1', 4),
      db.query('SELECT amount FROM ledger WHERE id = $1', 5),
    ])
    assert.equal(r1.rows[0].amount, 100)
    assert.equal(r2.rows[0].amount, 200)
    assert.equal(r3.rows.length, 0)
    assert.equal(r4.rows[0].amount, 400)
    assert.equal(r5.rows.length, 0)
  } finally {
    await db.close()
  }
})

test('plan cache and explicit PreparedStatement invalidate cleanly on DDL epoch change', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    await db.query('CREATE TABLE evolv (id INTEGER PRIMARY KEY, name TEXT)')
    await db.query('INSERT INTO evolv (id, name) VALUES ($1, $2)', 1, 'v1')

    const sql = 'SELECT * FROM evolv WHERE id = $1'
    const narrowSql = 'SELECT id, name FROM evolv WHERE id = $1'
    const stmt = db.prepare(sql)
    const narrowStmt = db.prepare(narrowSql)

    const pick = (row, keys) => Object.fromEntries(keys.map((k) => [k, row[k]]))
    assert.deepEqual(pick(db.querySync(sql, 1).rows[0], ['id', 'name']), { id: 1, name: 'v1' })
    assert.deepEqual(pick(stmt.executeSync(1).rows[0], ['id', 'name']), { id: 1, name: 'v1' })
    assert.deepEqual(db.querySync(narrowSql, 1).rows, [{ id: 1, name: 'v1' }])
    assert.deepEqual(narrowStmt.executeSync(1).rows, [{ id: 1, name: 'v1' }])

    await db.query('DROP TABLE evolv')
    await db.query('CREATE TABLE evolv (id INTEGER PRIMARY KEY, name TEXT, extra INTEGER)')
    await db.query('INSERT INTO evolv (id, name, extra) VALUES ($1, $2, $3)', 1, 'v2', 77)

    const keys = ['id', 'name', 'extra']
    const expected = { id: 1, name: 'v2', extra: 77 }
    assert.deepEqual(pick(db.querySync(sql, 1).rows[0], keys), expected)
    assert.deepEqual(pick((await db.query(sql, 1)).rows[0], keys), expected)
    assert.deepEqual(pick(stmt.executeSync(1).rows[0], keys), expected)
    assert.deepEqual(pick((await stmt.execute(1)).rows[0], keys), expected)
    assert.deepEqual(db.querySync(narrowSql, 1).rows, [{ id: 1, name: 'v2' }])
    assert.deepEqual(narrowStmt.executeSync(1).rows, [{ id: 1, name: 'v2' }])
    narrowStmt.close()
    stmt.close()
  } finally {
    await db.close()
  }
})

test('error codes match legacy JSON-RPC on direct async and sync paths', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    await db.query('CREATE TABLE errs (id INTEGER PRIMARY KEY)')

    await assert.rejects(
      db.query('SELECT * FROM errs WHERE id = $1', [1, 2]),
      (e) => e instanceof RedDBError && e.code === 'INVALID_PARAMS',
    )
    assert.throws(
      () => db.querySync('SELECT * FROM errs WHERE id = $1', [1, 2]),
      (e) => e instanceof RedDBError && e.code === 'INVALID_PARAMS',
    )

    await assert.rejects(
      db.query('NOT VALID SQL $$$'),
      (e) => e instanceof RedDBError && e.code === 'QUERY_ERROR',
    )
    assert.throws(
      () => db.querySync('NOT VALID SQL $$$'),
      (e) => e instanceof RedDBError && e.code === 'QUERY_ERROR',
    )

    for (const bad of [Symbol('s'), new Date(Number.NaN), ['not-a-number'], 1n << 80n, new Map()]) {
      assert.throws(
        () => db.query('SELECT $1', [bad]),
        (e) => e instanceof RedDBError && e.code === 'UNSUPPORTED_PARAM',
      )
      assert.throws(
        () => db.querySync('SELECT $1', [bad]),
        (e) => e instanceof RedDBError && e.code === 'UNSUPPORTED_PARAM',
      )
    }

    assert.throws(
      () => db.querySync('SELECT $1', { $number: '9007199254740993' }),
      (e) => e instanceof RedDBError && e.code === 'UNSUPPORTED_EXACT_NUMBER',
    )
  } finally {
    await db.close()
  }

  await assert.rejects(db.query('SELECT 1'), (e) => e instanceof RedDBError && e.code === 'CLIENT_CLOSED')
  assert.throws(() => db.querySync('SELECT 1'), (e) => e instanceof RedDBError && e.code === 'CLIENT_CLOSED')
})

test('clean close() releases file lock and persists direct writes', nativeOpts, async () => {
  const dir = await mkdtemp(path.join(tmpdir(), 'reddb-direct-close-'))
  const file = path.join(dir, 'direct.rdb')
  try {
    const first = await connect(`file://${file}`)
    first.querySync('CREATE TABLE persist_t (id INTEGER PRIMARY KEY, label TEXT)')
    const stmt = first.prepare('INSERT INTO persist_t (id, label) VALUES ($1, $2)')
    stmt.executeSync(10, 'saved-direct')
    stmt.close()
    await first.close()

    const second = await connect(`file://${file}`)
    const res = second.querySync('SELECT label FROM persist_t WHERE id = $1', 10)
    assert.equal(res.rows[0].label, 'saved-direct')
    await second.close()

    const third = await connect(`file://${file}`)
    await third.close()
    const files = await readdir(dir)
    assert.ok(files.includes('direct.rdb'))
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('queryDirect keeps UUID-shaped strings as TEXT for TEXT columns and coerces for UUID columns', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    await db.query('CREATE TABLE text_ids (id TEXT PRIMARY KEY, label TEXT)')
    await db.query('CREATE INDEX idx_text_ids_id ON text_ids (id) USING HASH')
    await db.query('CREATE TABLE uuid_ids (id UUID PRIMARY KEY, label TEXT)')
    await db.query('CREATE INDEX idx_uuid_ids_id ON uuid_ids (id) USING HASH')

    const u1 = '00112233-4455-6677-8899-aabbccddeeff'
    const u2 = '11223344-5566-7788-99aa-bbccddeeff00'

    await db.query('INSERT INTO text_ids (id, label) VALUES ($1, $2)', [u1, 'alpha'])
    db.querySync('INSERT INTO text_ids (id, label) VALUES ($1, $2)', [u2, 'beta'])
    await db.query('UPDATE text_ids SET label = $1 WHERE id = $2', ['alpha-2', u1])

    const textHit = await db.query('SELECT id, label FROM text_ids WHERE id = $1', [u1])
    assert.deepEqual(textHit.rows, [{ id: u1, label: 'alpha-2' }])
    const textSyncHit = db.querySync('SELECT id, label FROM text_ids WHERE id = $1', [u2])
    assert.deepEqual(textSyncHit.rows, [{ id: u2, label: 'beta' }])

    // Native 16-byte UUID column accepts both plain UUID string and explicit {$uuid} envelope.
    await db.query('INSERT INTO uuid_ids (id, label) VALUES ($1, $2)', [u1, 'u-alpha'])
    await db.query('INSERT INTO uuid_ids (id, label) VALUES ($1, $2)', [{ $uuid: u2 }, 'u-beta'])

    const uuidHit1 = await db.query('SELECT id, label FROM uuid_ids WHERE id = $1', [u1])
    assert.deepEqual(uuidHit1.rows, [{ id: u1, label: 'u-alpha' }])
    const uuidHit2 = db.querySync('SELECT id, label FROM uuid_ids WHERE id = $1', [{ $uuid: u2 }])
    assert.deepEqual(uuidHit2.rows, [{ id: u2, label: 'u-beta' }])

    // JSON_REMOVE end-to-end through queryDirect (single path, variadic paths, array shift, root '$').
    await db.query('CREATE TABLE docs_rm (id INTEGER PRIMARY KEY, payload TEXT)')
    await db.query(
      'INSERT INTO docs_rm (id, payload) VALUES ($1, $2)',
      [1, JSON.stringify({ a: 1, b: { keep: true, drop: 'x' }, arr: [10, 20, 30, 40] })],
    )
    const rm1 = await db.query(
      "SELECT json_remove(payload, '$.a', '$.b.drop') AS out_doc, json_remove(payload, '$.arr[1]', '$.arr[1]') AS arr_doc, json_remove(payload, '$') AS root_rm FROM docs_rm WHERE id = $1",
      [1],
    )
    assert.deepEqual(rm1.rows[0].out_doc, { b: { keep: true }, arr: [10, 20, 30, 40] })
    assert.deepEqual(rm1.rows[0].arr_doc.arr, [10, 40])
    assert.equal(rm1.rows[0].root_rm, null)
  } finally {
    await db.close()
  }
})
