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

test('sync methods reject with ASYNC_WRITE_IN_FLIGHT while an async write is pending and classify cache stays bounded', async () => {
  const engine = fakeDirectEngine()
  const client = new NativeRpcClient(engine)
  const db = new RedDB(client, { transport: 'embedded' })
  const stmt = db.prepare('SELECT $1')

  // Un-awaited async write sets writeTail.
  const pendingWrite = db.query('INSERT INTO items VALUES (1)')
  assert.throws(
    () => db.querySync('SELECT 1'),
    (err) => err instanceof RedDBError && err.code === 'ASYNC_WRITE_IN_FLIGHT',
  )
  assert.throws(
    () => stmt.executeSync(1),
    (err) => err instanceof RedDBError && err.code === 'ASYNC_WRITE_IN_FLIGHT',
  )
  assert.throws(
    () => stmt.allSync(1),
    (err) => err instanceof RedDBError && err.code === 'ASYNC_WRITE_IN_FLIGHT',
  )
  assert.throws(
    () => stmt.getSync(1),
    (err) => err instanceof RedDBError && err.code === 'ASYNC_WRITE_IN_FLIGHT',
  )
  assert.throws(
    () => stmt.runSync(1),
    (err) => err instanceof RedDBError && err.code === 'ASYNC_WRITE_IN_FLIGHT',
  )
  assert.throws(
    () => db.transactionSync(() => 1),
    (err) => err instanceof RedDBError && err.code === 'ASYNC_WRITE_IN_FLIGHT',
  )
  assert.equal(db.inTransaction, false)

  await pendingWrite
  // Once awaited, sync calls work again cleanly.
  assert.equal(db.querySync('SELECT 1').rows[0].ok, true)
  assert.equal(stmt.getSync(7).ok, true)

  // Bounded classify cache never exceeds 512 entries and skips long SQL (> 2048 chars).
  for (let i = 0; i < 600; i++) {
    db.querySync(`SELECT ${i}`)
  }
  assert.ok(client.sqlClassifyCache.size <= 512, `expected <= 512, got ${client.sqlClassifyCache.size}`)
  const longSql = `SELECT '${'x'.repeat(2100)}'`
  db.querySync(longSql)
  assert.equal(client.sqlClassifyCache.has(longSql), false)

  stmt.close()
  await db.close()
  assert.equal(client.sqlClassifyCache.size, 0)
})

test('runManySync forwards one batch and uses the native statement guards', async () => {
  const engine = fakeDirectEngine()
  const calls = []
  const handle = {
    runManySync(rows) {
      calls.push(rows)
      return { changes: rows.length, affected: rows.length }
    },
    close() { return true },
  }
  engine.prepareStatement = () => handle
  const db = new RedDB(new NativeRpcClient(engine), { transport: 'embedded' })
  const sql = 'INSERT INTO items (id) VALUES ($1)'
  const stmt = db.prepare(sql)
  const rows = [[1], [2]]
  const pending = db.query('INSERT INTO items VALUES (3)')
  assert.throws(() => stmt.runManySync(rows), { code: 'ASYNC_WRITE_IN_FLIGHT' })
  await pending
  assert.deepEqual(stmt.runManySync(rows), { changes: 2, affected: 2 })
  assert.equal(calls.length, 1)
  assert.equal(calls[0], rows)
  stmt.close()
  assert.throws(() => stmt.runManySync(rows), { code: 'INVALID_ARGUMENT' })
  engine.prepareStatement = () => ({})
  assert.throws(() => db.prepare(sql).runManySync(rows), { code: 'UNSUPPORTED_TRANSPORT' })
  await db.close()
})

test('runManySync commits one batch, rolls back duplicates and persists only successes', nativeOpts, async () => {
  const dir = await mkdtemp(path.join(tmpdir(), 'reddb-batch-'))
  const url = `file://${path.join(dir, 'batch.rdb')}`
  let db
  try {
    db = await connect(url)
    db.querySync('CREATE TABLE batch_rows (id INTEGER PRIMARY KEY, val TEXT NOT NULL)')
    const put = db.prepare('INSERT INTO batch_rows (id, val) VALUES ($1, $2)')
    const rows = Array.from({ length: 257 }, (_, i) => [i, `row-${i}`])
    assert.deepEqual(put.runManySync(rows), { changes: 257, affected: 257 })
    assert.throws(
      () => put.runManySync([[300, 'first'], [300, 'duplicate'], [301, 'last']]),
      (e) => e instanceof RedDBError && /duplicate|unique|primary/i.test(e.message),
    )
    assert.equal(db.client.engine.inTransaction(), false)
    assert.deepEqual(put.runSync(301, 'after'), { changes: 1, affected: 1 })
    put.close()
    await db.close()
    db = await connect(url)
    assert.deepEqual(
      db.querySync('SELECT id, val FROM batch_rows WHERE id >= 256 ORDER BY id').rows
        .map(({ id, val }) => ({ id, val })),
      [{ id: 256, val: 'row-256' }, { id: 301, val: 'after' }],
    )
  } finally {
    await db?.close()
    await rm(dir, { recursive: true, force: true })
  }
})

test('runManySync rolls back to its own savepoint and respects the outer transaction', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    db.querySync('CREATE TABLE batch_tx (id INTEGER PRIMARY KEY)')
    const put = db.prepare('INSERT INTO batch_tx (id) VALUES ($1)')
    const ids = () => db.querySync('SELECT id FROM batch_tx ORDER BY id').rows.map((r) => r.id)
    db.transactionSync(() => {
      put.runSync(1)
      assert.throws(() => put.runManySync([[2], [1], [3]]), /duplicate|unique|primary/i)
      assert.deepEqual(ids(), [1])
      assert.equal(db.client.engine.inTransaction(), true)
      assert.deepEqual(put.runManySync([[2], [3]]), { changes: 2, affected: 2 })
      db.querySync('SAVEPOINT reddb_node_batch')
      put.runManySync([[4]])
      assert.deepEqual(ids(), [1, 2, 3, 4])
      db.querySync('ROLLBACK TO reddb_node_batch')
    })
    assert.deepEqual(ids(), [1, 2, 3])
    assert.throws(() => db.transactionSync(() => {
      put.runManySync([[4], [5]])
      put.runManySync([[6], [4]])
    }), /duplicate|unique|primary/i)
    assert.deepEqual(ids(), [1, 2, 3])
    db.querySync('BEGIN READ ONLY')
    assert.throws(() => put.runManySync([[7]]), /read.only/i)
    db.querySync('ROLLBACK')
    put.close()
  } finally {
    await db.close()
  }
})

test('runManySync validates every bind and rejects invalid or oversized batches before writing', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    db.querySync('CREATE TABLE batch_args (id INTEGER PRIMARY KEY, val TEXT)')
    const put = db.prepare('INSERT INTO batch_args (id, val) VALUES ($1, $2)')
    assert.deepEqual(put.runManySync([]), { changes: 0, affected: 0 })
    for (const rows of [
      undefined, null, {}, [1], [null], [[1, 'ok'], [2]],
      new Array(65_537), [new Array(2 ** 32 - 1)],
    ]) {
      assert.throws(() => put.runManySync(rows), { code: 'INVALID_PARAMS' })
    }
    assert.throws(() => put.runManySync([[1, 'ok'], [2, Symbol()]]), { code: 'UNSUPPORTED_PARAM' })
    const read = db.prepare('SELECT id FROM batch_args')
    assert.throws(() => read.runManySync([[]]), { code: 'INVALID_ARGUMENT' })
    for (const nonDmlSql of ['DELETE CONFIG app feature_flag', 'DELETE KV batch_guard_key']) {
      const nonDml = db.prepare(nonDmlSql)
      assert.throws(() => nonDml.runManySync([[]]), { code: 'INVALID_ARGUMENT' })
      assert.equal(db.client.engine.inTransaction(), false)
      nonDml.close()
    }
    const overVec = new Float32Array(16_777_217)
    assert.throws(() => put.runManySync([[1, overVec]]), { code: 'INVALID_PARAMS' })
    assert.throws(() => put.runManySync([[1, new Array(16_777_217)]]), { code: 'INVALID_PARAMS' })
    const half = new Uint8Array(32 * 1024 * 1024)
    assert.throws(
      () => put.runManySync([[1, half], [2, half], [3, 'x']]),
      { code: 'INVALID_PARAMS' },
    )
    assert.throws(
      () => put.runManySync([[1, half], [2, half], [3, { nested: 'x' }]]),
      { code: 'INVALID_PARAMS' },
    )
    assert.deepEqual(read.allSync(), [])
    const row = [1, 'value']
    Object.defineProperty(row, 1, {
      get() {
        put.close()
        return 'closed'
      },
    })
    assert.throws(() => put.runManySync([row]), { code: 'INVALID_ARGUMENT' })
    assert.deepEqual(read.allSync(), [])
    read.close()
  } finally {
    await db.close()
  }
})

test('runManySync preserves binding order and sums affected rows across DML and DDL refresh', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    db.querySync('CREATE TABLE batch_dml (id INTEGER PRIMARY KEY, val TEXT)')
    const pair = db.prepare("INSERT INTO batch_dml (id, val) VALUES ($2, $1), ($3, 'fixed')")
    const update = db.prepare('UPDATE batch_dml SET val = $1 WHERE id = $2')
    const remove = db.prepare('DELETE FROM batch_dml WHERE id = $1')
    db.querySync('ALTER TABLE batch_dml ADD COLUMN extra INTEGER')
    assert.deepEqual(pair.runManySync([['one', 1, 2], ['three', 3, 4]]), { changes: 4, affected: 4 })
    assert.deepEqual(update.runManySync([['new', 4], ['miss', 5]]), { changes: 1, affected: 1 })
    assert.deepEqual(remove.runManySync([[3], [3]]), { changes: 1, affected: 1 })
    assert.deepEqual(
      db.querySync('SELECT id, val FROM batch_dml ORDER BY id').rows
        .map(({ id, val }) => ({ id, val })),
      [
        { id: 1, val: 'one' }, { id: 2, val: 'fixed' }, { id: 4, val: 'new' },
      ],
    )
    pair.close()
    update.close()
    remove.close()
  } finally {
    await db.close()
  }
})

test('db.transactionSync validates callbacks, commits, rolls back on error, and rejects nested/async', () => {
  const engine = fakeDirectEngine()
  const db = new RedDB(new NativeRpcClient(engine), { transport: 'embedded' })

  const out = db.transactionSync((tx) => {
    tx.querySync('INSERT INTO items VALUES (1)')
    assert.equal(db.inTransaction, true)
    assert.throws(
      () => db.transactionSync(() => 'nested'),
      (err) => err instanceof RedDBError && err.code === 'NESTED_TX_NOT_SUPPORTED',
    )
    assert.throws(
      () => tx.transactionSync(() => 'nested'),
      (err) => err instanceof RedDBError && err.code === 'NESTED_TX_NOT_SUPPORTED',
    )
    return 42
  })
  assert.equal(out, 42)
  assert.equal(db.inTransaction, false)
  assert.equal(engine.inTransaction(), false)

  assert.throws(
    () => db.transactionSync(() => {
      throw new Error('sync-boom')
    }),
    /sync-boom/,
  )
  assert.equal(db.inTransaction, false)
  assert.equal(engine.inTransaction(), false)

  assert.throws(
    () => db.transactionSync(async () => 123),
    TypeError,
  )
  assert.equal(db.inTransaction, false)
  assert.equal(engine.inTransaction(), false)

  assert.throws(() => db.transactionSync('not-a-fn'), TypeError)

  const rpcOnlyDb = new RedDB({ call: async () => ({}), close: async () => {} })
  assert.throws(
    () => rpcOnlyDb.transactionSync(() => 1),
    (err) => err instanceof RedDBError && err.code === 'UNSUPPORTED_TRANSPORT',
  )
})

test('native version handshake avoids the worker pool and preserves RPC errors', async () => {
  const client = new NativeRpcClient({
    callSync(line) {
      const { method, id } = JSON.parse(line)
      assert.equal(method, 'version')
      return JSON.stringify(id === 1
        ? { id, result: '1.0' }
        : { id, error: { code: 'VERSION_ERROR', message: 'unavailable' } })
    },
    call() { throw new Error('unexpected async dispatch') },
  })
  assert.equal(await client.call('version'), '1.0')
  await assert.rejects(client.call('version'), { code: 'VERSION_ERROR' })
})

test('native prepared bindings preserve long keys, UTF-8 boundaries and embedded NULs', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    const key = 'long_column_'.repeat(6)
    db.querySync(`CREATE TABLE strings (id INTEGER PRIMARY KEY, ${key} TEXT, a TEXT, b TEXT, c TEXT)`)
    const put = db.prepare(`INSERT INTO strings (id, ${key}, a, b, c) VALUES ($1, $2, $3, $4, $5)`)
    const read = db.prepare(`SELECT ${key}, a, b, c FROM strings WHERE id = $1`)
    for (const n of [0, 58, 59, 60, 61, 62, 63, 64, 256]) {
      const value = 'x'.repeat(n) + '🦀fim'
      const args = [n, value, 'a\0b', 'é', '']
      if (n % 2 === 0) put.runSync(...args)
      else await put.run(...args)
      assert.deepEqual(read.getSync(n), { [key]: value, a: 'a\0b', b: 'é', c: '' })
    }
    put.close()
    read.close()
  } finally {
    await db.close()
  }
})

test('native prepared get preserves aliases and column order across misses and schema changes', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    db.querySync('CREATE TABLE point_keys (id INTEGER PRIMARY KEY, val TEXT)')
    db.querySync("INSERT INTO point_keys (id, val) VALUES (1, 'one'), (2, 'two')")
    const read = db.prepare('SELECT val AS label, id AS num FROM point_keys WHERE id = $1 LIMIT 1')
    assert.equal(read.getSync(3), undefined)
    const first = read.getSync(1)
    assert.deepEqual(first, { label: 'one', num: 1 })
    assert.deepEqual(Object.keys(first), ['label', 'num'])
    first.label = 'edited'
    assert.deepEqual(read.getSync(1), { label: 'one', num: 1 })
    assert.deepEqual(read.raw().getSync(2), ['two', 2])
    assert.equal(read.getSync(3), undefined)
    db.querySync('DROP TABLE point_keys')
    db.querySync('CREATE TABLE point_keys (val TEXT, id INTEGER PRIMARY KEY)')
    db.querySync("INSERT INTO point_keys (val, id) VALUES ('new', 1)")
    assert.deepEqual(read.raw(false).getSync(1), { label: 'new', num: 1 })
    assert.deepEqual(await read.get(1), { label: 'new', num: 1 })
    read.close()
  } finally {
    await db.close()
  }
})

test('native prepared point reads follow SQL savepoints, writes, rollback and DDL', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    const create = 'CREATE TABLE point_tx (id INTEGER PRIMARY KEY, val TEXT NOT NULL)'
    db.querySync(create)
    db.querySync("INSERT INTO point_tx (id, val) VALUES (1, 'original')")
    const sql = 'SELECT id, val FROM point_tx WHERE id = $1'
    const read = db.prepare(sql)
    const raw = db.prepare(sql).raw()
    const check = (id, val) => {
      assert.deepEqual(read.getSync(id), val === undefined ? undefined : { id, val })
      assert.deepEqual(raw.getSync(id), val === undefined ? undefined : [id, val])
    }
    assert.throws(() => db.transactionSync(() => {
      check(1, 'original')
      check(2)
      const before = read.executeSync(1)
      db.querySync("UPDATE point_tx SET val = 'changed' WHERE id = 1")
      check(1, 'changed')
      const after = read.executeSync(1)
      assert.deepEqual(after.columns, before.columns)
      assert.deepEqual(Object.keys(after.rows[0]), Object.keys(before.rows[0]))
      db.querySync('SAVEPOINT before_insert')
      db.querySync("INSERT INTO point_tx (id, val) VALUES (2, 'new')")
      check(2, 'new')
      db.querySync('ROLLBACK TO before_insert')
      check(2)
      check(1, 'changed')
      db.querySync('DELETE FROM point_tx WHERE id = 1')
      check(1)
      throw new Error('cancel point tx')
    }), /cancel point tx/)
    check(1, 'original')
    check(2)
    db.querySync('DROP TABLE point_tx')
    db.querySync(create)
    db.querySync("INSERT INTO point_tx (id, val) VALUES (1, 'recreated')")
    db.transactionSync(() => check(1, 'recreated'))
    raw.close()
    read.close()
  } finally {
    await db.close()
  }
})

test('PreparedStatement all/get/run/raw APIs work end-to-end on native addon without leaking system columns', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    db.querySync(
      'CREATE TABLE stmt_users (id INTEGER PRIMARY KEY, org_id INTEGER NOT NULL, name TEXT NOT NULL, score FLOAT NOT NULL)',
    )
    db.querySync('CREATE INDEX idx_stmt_users_org_score ON stmt_users (org_id, score)')

    const insertStmt = db.prepare(
      'INSERT INTO stmt_users (id, org_id, name, score) VALUES ($1, $2, $3, $4)',
    )
    for (let i = 1; i <= 10; i++) {
      const summary = insertStmt.runSync(i, 7, `User ${i}`, i * 10.5)
      assert.deepEqual(summary, { changes: 1, affected: 1 })
    }
    const asyncIns = await insertStmt.run(11, 7, 'User 11', 115.5)
    assert.deepEqual(asyncIns, { changes: 1, affected: 1 })
    insertStmt.close()

    const systemCols = [
      'rid',
      'rcollection',
      'rkind',
      'rtenant',
      'rcreated_at',
      'rupdated_at',
      'collection',
      'kind',
      'tenant',
      'created_at',
      'updated_at',
    ]

    // 1. Explicit SELECT on fast PK lookup: only projected columns, no system columns!
    const pointStmt = db.prepare('SELECT name, id, score FROM stmt_users WHERE id = $1')
    const oneRow = pointStmt.getSync(3)
    assert.deepEqual(oneRow, { name: 'User 3', id: 3, score: 31.5 })
    for (const sys of systemCols) {
      assert.equal(Object.hasOwn(oneRow, sys), false, `point getSync leaked ${sys}`)
    }
    assert.equal(pointStmt.getSync(999), undefined)
    assert.equal(await pointStmt.get(999), undefined)
    assert.deepEqual(await pointStmt.get(4), { name: 'User 4', id: 4, score: 42 })
    assert.deepEqual(pointStmt.allSync(3), [{ name: 'User 3', id: 3, score: 31.5 }])
    assert.deepEqual(await pointStmt.all(3), [{ name: 'User 3', id: 3, score: 31.5 }])
    assert.deepEqual(pointStmt.allSync(999), [])

    // Raw mode preserves exact SQL SELECT column order (name, id, score).
    assert.equal(pointStmt.raw(), pointStmt)
    assert.deepEqual(pointStmt.getSync(3), ['User 3', 3, 31.5])
    assert.deepEqual(await pointStmt.get(4), ['User 4', 4, 42])
    assert.deepEqual(pointStmt.allSync(3), [['User 3', 3, 31.5]])
    assert.deepEqual(await pointStmt.all(3), [['User 3', 3, 31.5]])
    assert.equal(pointStmt.getSync(999), undefined)
    pointStmt.raw(false)
    assert.deepEqual(pointStmt.getSync(3), { name: 'User 3', id: 3, score: 31.5 })
    pointStmt.close()

    // 2. Explicit SELECT on multi-row table scan (non-fast-point path): NO system columns leaked!
    const scanStmt = db.prepare(
      'SELECT name, id FROM stmt_users WHERE id <= $1 ORDER BY id ASC',
    )
    const scanned = scanStmt.allSync(3)
    assert.deepEqual(scanned, [
      { name: 'User 1', id: 1 },
      { name: 'User 2', id: 2 },
      { name: 'User 3', id: 3 },
    ])
    for (const row of scanned) {
      assert.deepEqual(Object.keys(row), ['name', 'id'])
      for (const sys of systemCols) {
        assert.equal(Object.hasOwn(row, sys), false, `scan allSync leaked ${sys}`)
      }
    }
    const scanFirst = scanStmt.getSync(3)
    assert.deepEqual(scanFirst, { name: 'User 1', id: 1 })
    assert.deepEqual(Object.keys(scanFirst), ['name', 'id'])
    assert.deepEqual(scanStmt.raw().allSync(3), [
      ['User 1', 1],
      ['User 2', 2],
      ['User 3', 3],
    ])
    assert.deepEqual(scanStmt.getSync(3), ['User 1', 1])
    assert.deepEqual(await scanStmt.all(2), [
      ['User 1', 1],
      ['User 2', 2],
    ])
    scanStmt.close()

    // 3. Explicit selection of a system column (`rid`) includes ONLY `rid` + selected cols.
    const ridStmt = db.prepare('SELECT id, rid FROM stmt_users WHERE id <= $1 ORDER BY id ASC')
    const ridRow = ridStmt.getSync(1)
    assert.equal(ridRow.id, 1)
    assert.equal(typeof ridRow.rid, 'number')
    assert.equal(Object.hasOwn(ridRow, 'rcollection'), false)
    assert.equal(Object.hasOwn(ridRow, 'rkind'), false)
    ridStmt.close()

    // 4. SELECT * works with allSync / getSync / raw() / executeSync.
    const starStmt = db.prepare('SELECT * FROM stmt_users WHERE id = $1')
    const starRow = starStmt.getSync(2)
    assert.equal(starRow.id, 2)
    assert.equal(starRow.org_id, 7)
    assert.equal(starRow.name, 'User 2')
    assert.equal(starRow.score, 21)
    const starRaw = starStmt.raw().getSync(2)
    assert.ok(Array.isArray(starRaw))
    assert.ok(starRaw.includes('User 2'))
    starStmt.close()

    // 5. Fast range-limit query (3 params) via prepared statement.
    const rangeStmt = db.prepare(
      'SELECT id, name, score FROM stmt_users WHERE org_id = $1 AND score BETWEEN $2 AND $3 ORDER BY score DESC, id ASC LIMIT 3 OFFSET 1',
    )
    const rangeRows = rangeStmt.allSync(7, 20.0, 100.0)
    assert.deepEqual(rangeRows, [
      { id: 8, name: 'User 8', score: 84 },
      { id: 7, name: 'User 7', score: 73.5 },
      { id: 6, name: 'User 6', score: 63 },
    ])
    assert.deepEqual(Object.keys(rangeRows[0]), ['id', 'name', 'score'])
    rangeStmt.close()

    // 6. Fast UPDATE prepared token: hit, missing PK fallback (0 changes), and DDL epoch invalidation.
    const updStmt = db.prepare('UPDATE stmt_users SET name = $1 WHERE id = $2')
    assert.deepEqual(updStmt.runSync('Renamed 5', 5), { changes: 1, affected: 1 })
    assert.deepEqual(await updStmt.run('Renamed 6', 6), { changes: 1, affected: 1 })
    assert.deepEqual(updStmt.runSync('Ghost', 999), { changes: 0, affected: 0 })
    assert.equal(db.querySync('SELECT name FROM stmt_users WHERE id = $1', 5).rows[0].name, 'Renamed 5')
    assert.equal(db.querySync('SELECT name FROM stmt_users WHERE id = $1', 6).rows[0].name, 'Renamed 6')

    db.querySync("ALTER TABLE stmt_users ADD COLUMN tag TEXT DEFAULT 'v1'")
    assert.deepEqual(updStmt.runSync('After Alter', 5), { changes: 1, affected: 1 })
    assert.equal(db.querySync('SELECT name FROM stmt_users WHERE id = $1', 5).rows[0].name, 'After Alter')
    updStmt.close()

    // 7. DELETE via runSync.
    const delStmt = db.prepare('DELETE FROM stmt_users WHERE id = $1')
    assert.deepEqual(delStmt.runSync(11), { changes: 1, affected: 1 })
    assert.deepEqual(delStmt.runSync(11), { changes: 0, affected: 0 })
    delStmt.close()

    // 8. Closed statement rejects/throws cleanly.
    assert.throws(() => delStmt.runSync(1), (e) => e instanceof RedDBError && e.code === 'INVALID_ARGUMENT')
    await assert.rejects(delStmt.run(1), (e) => e instanceof RedDBError && e.code === 'INVALID_ARGUMENT')
    assert.throws(() => delStmt.raw(true), (e) => e instanceof RedDBError && e.code === 'INVALID_ARGUMENT')
    assert.equal(delStmt.close(), false)
  } finally {
    await db.close()
  }
})

test('native prepared ordered pages preserve shape across dense keys, gaps and rollback', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    db.querySync('CREATE TABLE page_rows (id INTEGER PRIMARY KEY, title TEXT)')
    db.querySync("INSERT INTO page_rows (id, title) VALUES (3, 'c'), (1, 'a'), (2, NULL), (8, 'h')")
    const sql = 'SELECT title, id FROM page_rows WHERE id >= $1 ORDER BY id LIMIT 3'
    const page = db.prepare(sql)
    const dense = [{ title: 'a', id: 1 }, { title: null, id: 2 }, { title: 'c', id: 3 }]
    assert.deepEqual(page.allSync(1), dense)
    assert.deepEqual(page.getSync(1), dense[0])
    assert.deepEqual(page.raw().allSync(1), [['a', 1], [null, 2], ['c', 3]])
    assert.deepEqual(page.allSync(2), [[null, 2], ['c', 3], ['h', 8]])
    assert.deepEqual(page.raw(false).allSync(8), [{ title: 'h', id: 8 }])
    assert.deepEqual(page.allSync(9), [])
    assert.deepEqual(page.executeSync(1).columns, db.querySync(sql, 1).columns)
    assert.throws(() => db.transactionSync(() => {
      db.querySync('DELETE FROM page_rows WHERE id = 2')
      assert.deepEqual(page.allSync(1), [dense[0], dense[2], { title: 'h', id: 8 }])
      throw new Error('rollback page')
    }), /rollback page/)
    assert.deepEqual(await page.all(1), dense)
    page.close()
  } finally {
    await db.close()
  }
})

test('native prepared ordered pages fall back for universal source table names', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    db.querySync('CREATE TABLE mixed (id INTEGER PRIMARY KEY)')
    db.querySync('CREATE TABLE companion (id INTEGER PRIMARY KEY)')
    db.querySync('INSERT INTO mixed (id) VALUES (1), (2)')
    db.querySync('INSERT INTO companion (id) VALUES (1), (2)')
    const stmt = db.prepare('SELECT id FROM mixed WHERE id >= $1 ORDER BY id LIMIT 2')
    assert.deepEqual(stmt.allSync(1), stmt.executeSync(1).rows)
    stmt.close()
  } finally {
    await db.close()
  }
})

test('batched handle scope materializes large row sets (> 256 rows) accurately', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    db.querySync('CREATE TABLE big_rows (id INTEGER PRIMARY KEY, label TEXT NOT NULL)')
    const ins = db.prepare('INSERT INTO big_rows (id, label) VALUES ($1, $2)')
    db.transactionSync(() => {
      for (let i = 1; i <= 600; i++) {
        ins.runSync(i, `row-${i}`)
      }
    })
    ins.close()

    const sel = db.prepare('SELECT id, label FROM big_rows ORDER BY id ASC')
    const objects = sel.allSync()
    assert.equal(objects.length, 600)
    assert.deepEqual(objects[0], { id: 1, label: 'row-1' })
    assert.deepEqual(objects[255], { id: 256, label: 'row-256' })
    assert.deepEqual(objects[256], { id: 257, label: 'row-257' })
    assert.deepEqual(objects[599], { id: 600, label: 'row-600' })
    assert.deepEqual(Object.keys(objects[300]), ['id', 'label'])

    const rawRows = sel.raw().allSync()
    assert.equal(rawRows.length, 600)
    assert.deepEqual(rawRows[0], [1, 'row-1'])
    assert.deepEqual(rawRows[599], [600, 'row-600'])

    const envRes = sel.executeSync()
    assert.equal(envRes.rows.length, 600)
    assert.equal(envRes.rows[599].label, 'row-600')
    sel.close()
  } finally {
    await db.close()
  }
})

test('db.transactionSync commits, rolls back, and preserves txActive state end-to-end on native addon', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    db.querySync('CREATE TABLE sync_tx (id INTEGER PRIMARY KEY, val TEXT NOT NULL)')
    const ins = db.prepare('INSERT INTO sync_tx (id, val) VALUES ($1, $2)')
    const upd = db.prepare('UPDATE sync_tx SET val = $1 WHERE id = $2')
    const sel = db.prepare('SELECT id, val FROM sync_tx ORDER BY id ASC')

    const committed = db.transactionSync((tx) => {
      ins.runSync(1, 'a')
      tx.querySync('INSERT INTO sync_tx (id, val) VALUES ($1, $2)', 2, 'b')
      upd.runSync('a-updated', 1)
      assert.equal(db.inTransaction, true)
      assert.equal(db.client.sqlTxActive, true)
      return sel.allSync().length
    })
    assert.equal(committed, 2)
    assert.equal(db.inTransaction, false)
    assert.equal(db.client.sqlTxActive, false)
    assert.deepEqual(sel.allSync(), [
      { id: 1, val: 'a-updated' },
      { id: 2, val: 'b' },
    ])

    // Thrown error rolls back all writes (including prepared statements) and restores tx state.
    assert.throws(
      () =>
        db.transactionSync((tx) => {
          ins.runSync(3, 'rolled-back')
          upd.runSync('should-revert', 1)
          const innerStmt = tx.prepare('INSERT INTO sync_tx (id, val) VALUES ($1, $2)')
          innerStmt.runSync(4, 'also-rolled-back')
          innerStmt.close()
          throw new Error('rollback-me')
        }),
      /rollback-me/,
    )
    assert.equal(db.inTransaction, false)
    assert.equal(db.client.sqlTxActive, false)
    assert.deepEqual(sel.allSync(), [
      { id: 1, val: 'a-updated' },
      { id: 2, val: 'b' },
    ])

    // Nested transactionSync fails without poisoning outer transaction.
    db.transactionSync((tx) => {
      ins.runSync(5, 'outer-kept')
      assert.throws(
        () => db.transactionSync(() => ins.runSync(6, 'never')),
        (e) => e instanceof RedDBError && e.code === 'NESTED_TX_NOT_SUPPORTED',
      )
      assert.throws(
        () => tx.transactionSync(() => ins.runSync(7, 'never')),
        (e) => e instanceof RedDBError && e.code === 'NESTED_TX_NOT_SUPPORTED',
      )
    })
    assert.equal(db.inTransaction, false)
    assert.equal(db.client.sqlTxActive, false)
    assert.deepEqual(sel.allSync(), [
      { id: 1, val: 'a-updated' },
      { id: 2, val: 'b' },
      { id: 5, val: 'outer-kept' },
    ])

    // Sync guard rejects sync call while an async write is in flight on real native addon.
    const inflight = db.query('INSERT INTO sync_tx (id, val) VALUES ($1, $2)', 8, 'async-row')
    assert.throws(
      () => sel.allSync(),
      (e) => e instanceof RedDBError && e.code === 'ASYNC_WRITE_IN_FLIGHT',
    )
    assert.throws(
      () => db.transactionSync(() => 1),
      (e) => e instanceof RedDBError && e.code === 'ASYNC_WRITE_IN_FLIGHT',
    )
    await inflight
    assert.equal(sel.allSync().length, 4)

    ins.close()
    upd.close()
    sel.close()
  } finally {
    await db.close()
  }
})

test('packed scratch buffer handles ASCII, nulls, booleans, floats, raw mode, fallback UTF-8/BigInt/Blob, and DDL refresh', nativeOpts, async () => {
  const db = await connect('memory://')
  try {
    db.querySync(
      'CREATE TABLE pack_t (id INTEGER PRIMARY KEY, name TEXT, flag BOOLEAN, score FLOAT, extra TEXT, raw_bin BLOB)',
    )
    const ins = db.prepare(
      'INSERT INTO pack_t (id, name, flag, score, extra, raw_bin) VALUES ($1, $2, $3, $4, $5, $6)',
    )
    ins.runSync(1, 'alice', true, 12.5, 'e1', null)
    ins.runSync(2, null, false, -3.25, '', null)
    ins.runSync(3, 'café-🚀', true, 0, 'utf8', null)
    ins.runSync(4, 'blob-row', false, 1.5, 'e4', new Uint8Array([1, 2, 3, 255]))
    for (let i = 5; i <= 30; i++) {
      ins.runSync(i, `row-${i}`, i % 2 === 0, i * 0.5, `x${i}`, null)
    }

    const q1 = db.prepare('SELECT name FROM pack_t WHERE id = $1')
    const q2 = db.prepare('SELECT id, flag FROM pack_t WHERE id = $1')
    const q3 = db.prepare('SELECT id, name, score FROM pack_t WHERE id = $1')
    const q4 = db.prepare('SELECT id, name, flag, score FROM pack_t WHERE id = $1')
    const q5 = db.prepare('SELECT id, name, flag, score, extra FROM pack_t WHERE id = $1')
    const qBlob = db.prepare('SELECT id, name, raw_bin FROM pack_t WHERE id = $1')
    const page3 = db.prepare('SELECT id, name, score FROM pack_t WHERE id >= $1 ORDER BY id LIMIT 25')
    const page5 = db.prepare('SELECT id, name, flag, score, extra FROM pack_t WHERE id >= $1 ORDER BY id LIMIT 5')

    // 1..5 col ASCII/null/bool/float packed hits + misses
    assert.deepEqual(q1.getSync(1), { name: 'alice' })
    assert.deepEqual(q1.getSync(2), { name: null })
    assert.equal(q1.getSync(999), undefined)
    assert.deepEqual(q2.getSync(1), { id: 1, flag: true })
    assert.deepEqual(q2.getSync(2), { id: 2, flag: false })
    assert.deepEqual(q3.getSync(1), { id: 1, name: 'alice', score: 12.5 })
    assert.deepEqual(q4.getSync(2), { id: 2, name: null, flag: false, score: -3.25 })
    assert.deepEqual(q5.getSync(1), { id: 1, name: 'alice', flag: true, score: 12.5, extra: 'e1' })

    // Raw mode toggle on packed statements
    assert.deepEqual(q4.raw(true).getSync(1), [1, 'alice', true, 12.5])
    assert.deepEqual(q4.raw(false).getSync(1), { id: 1, name: 'alice', flag: true, score: 12.5 })

    // Graceful fallback for non-ASCII UTF-8 and Blob values
    assert.deepEqual(q3.getSync(3), { id: 3, name: 'café-🚀', score: 0 })
    const bRow = qBlob.getSync(4)
    assert.equal(bRow.id, 4)
    assert.equal(bRow.name, 'blob-row')
    assert.deepEqual(Array.from(bRow.raw_bin), [1, 2, 3, 255])

    // Ordered page packed hits (pure ASCII slice 5..29) + fallback slice containing UTF-8 (1..25)
    const asciiPage = page3.allSync(5)
    assert.equal(asciiPage.length, 25)
    assert.deepEqual(asciiPage[0], { id: 5, name: 'row-5', score: 2.5 })
    assert.deepEqual(asciiPage[24], { id: 29, name: 'row-29', score: 14.5 })
    const asciiRaw = page3.raw(true).allSync(5)
    assert.deepEqual(asciiRaw[0], [5, 'row-5', 2.5])
    assert.deepEqual(asciiRaw[24], [29, 'row-29', 14.5])
    page3.raw(false)

    const utf8Page = page3.allSync(1)
    assert.equal(utf8Page.length, 25)
    assert.deepEqual(utf8Page[2], { id: 3, name: 'café-🚀', score: 0 })

    const fiveColPage = page5.allSync(5)
    assert.equal(fiveColPage.length, 5)
    assert.deepEqual(fiveColPage[0], { id: 5, name: 'row-5', flag: false, score: 2.5, extra: 'x5' })

    // Fast 2-arg UPDATE + 4-arg INSERT count path + duplicate error wrapping
    db.querySync(
      'CREATE TABLE fast_w (id INTEGER PRIMARY KEY, name TEXT NOT NULL, amount INTEGER NOT NULL, region TEXT NOT NULL)',
    )
    const ins4 = db.prepare('INSERT INTO fast_w (id, name, amount, region) VALUES ($1, $2, $3, $4)')
    const upd2 = db.prepare('UPDATE fast_w SET amount = $1 WHERE id = $2')
    assert.deepEqual(ins4.runSync(1, 'p1', 100, 'r01'), { changes: 1, affected: 1 })
    assert.throws(
      () => ins4.runSync(1, 'dup', 200, 'r02'),
      (err) => err instanceof RedDBError,
    )
    assert.deepEqual(upd2.runSync(-55, 1), { changes: 1, affected: 1 })
    const selW = db.prepare('SELECT id, name, amount, region FROM fast_w WHERE id = $1')
    assert.deepEqual(selW.getSync(1), { id: 1, name: 'p1', amount: -55, region: 'r01' })

    // Clean insideTx packed reads + DDL schema refresh
    db.transactionSync(() => {
      assert.deepEqual(selW.getSync(1), { id: 1, name: 'p1', amount: -55, region: 'r01' })
      assert.equal(selW.getSync(999), undefined)
    })

    // Single-row fast insert must preserve unique B-tree indexes (range scans see inserted rows).
    db.querySync('CREATE TABLE btree_pk (id INTEGER PRIMARY KEY, val TEXT NOT NULL)')
    db.querySync('CREATE UNIQUE INDEX idx_btree_pk_id ON btree_pk USING BTREE (id)')
    const insB = db.prepare('INSERT INTO btree_pk (id, val) VALUES ($1, $2)')
    insB.runSync(10, 'ten')
    insB.runSync(20, 'twenty')
    insB.runSync(15, 'fifteen')
    const selB = db.prepare('SELECT id, val FROM btree_pk WHERE id >= 10 AND id <= 20 ORDER BY id')
    assert.deepEqual(selB.allSync(), [
      { id: 10, val: 'ten' },
      { id: 15, val: 'fifteen' },
      { id: 20, val: 'twenty' },
    ])
    selB.close()
    insB.close()

    // Special column names (__proto__, duplicates) must define own properties safely via fallback
    const qProto = db.prepare('SELECT id AS "__proto__", name FROM pack_t WHERE id = $1')
    const protoRow = qProto.getSync(1)
    assert.equal(Object.getPrototypeOf(protoRow), Object.prototype)
    assert.equal(Object.prototype.hasOwnProperty.call(protoRow, '__proto__'), true)
    assert.equal(protoRow.__proto__, 1)
    assert.equal(protoRow.name, 'alice')
    const qDup = db.prepare('SELECT id, id FROM pack_t WHERE id = $1')
    assert.deepEqual(qDup.getSync(1), { id: 1 })
    assert.deepEqual(qDup.raw(true).getSync(1), [1, 1])
    qProto.close()
    qDup.close()

    for (const s of [ins, q1, q2, q3, q4, q5, qBlob, page3, page5, ins4, upd2, selW]) s.close()
  } finally {
    await db.close()
  }
})
