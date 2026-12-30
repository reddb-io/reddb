import { existsSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { dirname, resolve } from 'node:path'

import { connect, RedDBError } from '../src/index.js'

const HERE = dirname(fileURLToPath(import.meta.url))
const DEFAULT_BINARY = resolve(HERE, '..', '..', '..', 'target', 'debug', 'red')
const BINARY = process.env.REDDB_BINARY_PATH || DEFAULT_BINARY

if (!existsSync(BINARY)) {
  console.error(`SKIP: binary not found at ${BINARY}`)
  console.error('Run "cargo build" first or set REDDB_BINARY_PATH.')
  process.exit(0)
}

let passed = 0
let failed = 0

async function example(name, fn) {
  const db = await connect('memory://', { binary: BINARY })
  try {
    await fn(db)
    console.log(`  ok  ${name}`)
    passed++
  } catch (err) {
    console.error(`  FAIL ${name}\n        ${err.stack || err.message}`)
    failed++
  } finally {
    await db.close()
  }
}

function assert(cond, msg) {
  if (!cond) throw new Error(`assertion failed: ${msg}`)
}

await example('readme: quickstart', async (db) => {
  await db.insert('users', { name: 'Alice', age: 30 })
  await db.bulkInsert('users', [{ name: 'Bob' }, { name: 'Carol' }])

  const result = await db.query('SELECT * FROM users')
  assert(Array.isArray(result.rows), 'query returns rows')

  const doc = await db.documents.insert('events', { event_type: 'login', attempts: 1 })
  const patched = await db.documents.patch('events', doc.rid, { reviewed: true })
  assert(patched.event_type === 'login', 'patch preserves unrelated fields')

  await db.query('CREATE KV settings')
  const kv = db.kv('settings')
  await kv.put('characters:hansel', 'crumbs')
  assert((await kv.get('characters:hansel')) === 'crumbs', 'kv round trip')
})

await example('readme: documents helpers', async (db) => {
  const inserted = await db.documents.insert('events', {
    event_type: 'login',
    details: { ip: '10.0.0.7' },
  })
  const event = await db.documents.get('events', inserted.rid)
  assert(event.event_type === 'login', 'document get')
  const page = await db.documents.list('events', { filter: "event_type = 'login'", limit: 10 })
  assert(Array.isArray(page.items), 'document list')
  const updated = await db.documents.patch('events', inserted.rid, { reviewed: true })
  assert(updated.event_type === 'login', 'patch merge')
  const del = await db.documents.delete('events', inserted.rid)
  assert(del.deleted === true, 'delete returns { affected, deleted }')
})

await example('readme: kv helpers', async (db) => {
  await db.query('CREATE KV settings')
  const kv = db.kv('settings')
  await kv.set('characters:hansel', 'crumbs')
  assert((await kv.get('characters:hansel')) === 'crumbs', 'kv get')
  assert((await kv.exists('characters:hansel')).exists === true, 'kv exists')
  const list = await kv.list({ prefix: 'characters:' })
  assert(list.items.some((row) => row.key === 'characters:hansel'), 'kv list prefix')
  const del = await kv.delete('characters:hansel')
  assert(del.deleted === true, 'kv delete returns { affected, deleted }')
})

await example('readme: queue helpers', async (db) => {
  await db.queues.create('jobs')
  await db.queues.push('jobs', { task: 'ship' })
  assert((await db.queues.peek('jobs')).length >= 1, 'queue peek')
  assert((await db.queues.len('jobs')) === 1, 'queue len')
  assert((await db.queues.pop('jobs')).length === 1, 'queue pop')
  await db.queues.purge('jobs')
  assert((await db.queues.len('jobs')) === 0, 'queue purge resets len')
})

await example('readme: transactions', async (db) => {
  await db.query('CREATE TABLE audit (action TEXT)')

  const rid = await db.transaction(async (tx) => {
    const inserted = await tx.insert('tx_users', { name: 'Ada' })
    await tx.query('INSERT INTO audit (action) VALUES ($1)', 'created user')
    return inserted.rid
  })
  assert(rid != null, 'callback transaction returns value')

  const tx = db.tx()
  await tx.begin()
  await db.query("INSERT INTO audit (action) VALUES ('imperative')")
  await tx.commit()
  const r = await db.query("SELECT action FROM audit WHERE action = 'imperative'")
  assert((r.rows ?? []).length === 1, 'imperative commit persists')
})

await example('readme: errors', async (db) => {
  let raised = null
  try {
    await db.query('NOT VALID SQL')
  } catch (err) {
    raised = err
  }
  assert(raised instanceof RedDBError, 'invalid SQL throws RedDBError')
  assert(typeof raised.code === 'string', 'error exposes a code')
})

await example('readme: graph traversal', async (db) => {
  await db.query("INSERT INTO network NODE (label, node_type) VALUES ('gateway', 'Host')")
  await db.query("INSERT INTO network NODE (label, node_type) VALUES ('app', 'Host')")
  await db.query("INSERT INTO network NODE (label, node_type) VALUES ('db', 'Host')")
  await db.query("INSERT INTO network EDGE (label, from, to, weight) VALUES ('connects', 1024, 1025, 1.0)")
  await db.query("INSERT INTO network EDGE (label, from, to, weight) VALUES ('connects', 1025, 1026, 1.0)")
  await db.query("INSERT INTO network EDGE (label, from, to, weight) VALUES ('connects', 1024, 1026, 5.0)")

  const path = await db.query("GRAPH SHORTEST_PATH '1024' TO '1026' ALGORITHM dijkstra")
  assert(Array.isArray(path.rows), 'graph shortest_path returns rows')
  assert(path.rows[0].total_weight === 2, 'cheapest path totals weight 2')
})

await example('readme: vector search', async (db) => {
  await db.query("INSERT INTO embeddings VECTOR (dense, content) VALUES ([1.0, 0.0], 'gateway runbook')")
  await db.query("INSERT INTO embeddings VECTOR (dense, content) VALUES ([0.0, 1.0], 'database manual')")

  const hits = await db.query('SEARCH SIMILAR $1 COLLECTION embeddings LIMIT 1', [[1.0, 0.0]])
  assert(hits.rows.length === 1, 'vector search returns the nearest row')
  assert(hits.rows[0].score === 1, 'the identical vector scores exactly 1')
})

await example('readme: timeseries rollup', async (db) => {
  await db.query('CREATE TIMESERIES metrics RETENTION 7 d CHUNK_SIZE 64 DOWNSAMPLE 1h:5m:avg')
  const from = 1_796_601_600_000_000_001n
  const cpu = { metric: 'cpu.usage', tags: { host: 'srv-a' } }
  await db.timeseries.write('metrics', [
    { ...cpu, timestamp: from, value: 10 },
    { ...cpu, timestamp: from + 1n, value: 20 },
    { ...cpu, tags: { host: 'srv-b' }, timestamp: from + 300_000_000_000n, value: 30 },
  ])
  const window = { ...cpu, from, to: from + 60_000_000_000n }
  const points = await db.timeseries.range('metrics', { ...window, limit: 20 })
  const latest = await db.timeseries.latest('metrics', cpu)
  assert(points.length === 2 && points[0].timestamp === from, 'two points in the window')
  assert(latest?.timestamp === from + 1n, 'latest matching host')
  const times = []
  for await (const point of db.timeseries.stream('metrics', { ...window, batchSize: 1 })) {
    times.push(point.timestamp)
  }
  assert(times.length === 2 && times[1] === from + 1n, 'stream both nanoseconds')

  const rollup = await db.query(
    'SELECT time_bucket(5m) AS bucket, avg(value) AS avg_value, count(*) AS samples ' +
      "FROM metrics WHERE metric = 'cpu.usage' GROUP BY time_bucket(5m)",
  )
  assert(rollup.rows.length === 2, 'two five-minute buckets')
})

await example('readme: isolation level', async (db) => {
  await db.query('CREATE TABLE audit (action TEXT)')
  await db.query('BEGIN ISOLATION LEVEL SERIALIZABLE')
  await db.query("INSERT INTO audit (action) VALUES ('serializable write')")
  await db.query('COMMIT')
  const r = await db.query('SELECT action FROM audit')
  assert((r.rows ?? []).length === 1, 'serializable transaction commits')
})

await example('readme: serialization retry', async (db) => {
  const isSerializationConflict = (err) =>
    err instanceof RedDBError &&
    err.code === 'QUERY_ERROR' &&
    /serialization conflict/i.test(err.message)

  async function withRetry(fn, { maxRetries = 5 } = {}) {
    for (let attempt = 0; ; attempt++) {
      try {
        return await db.transaction(fn)
      } catch (err) {
        if (isSerializationConflict(err) && attempt < maxRetries) {
          await new Promise((r) => setTimeout(r, 2 ** attempt * 5))
          continue
        }
        throw err
      }
    }
  }

  await db.query('CREATE TABLE ledger (entry TEXT)')
  const result = await withRetry(async (tx) => {
    await tx.query("INSERT INTO ledger (entry) VALUES ('committed')")
    return 'ok'
  })
  assert(result === 'ok', 'retry loop runs the transaction to commit')

  assert(
    isSerializationConflict(
      new RedDBError('QUERY_ERROR', 'serialization conflict: table row accounts/1 was modified by concurrent transaction 42'),
    ),
    'classifies a serialization conflict',
  )
  assert(
    !isSerializationConflict(new RedDBError('QUERY_ERROR', 'syntax error near FROM')),
    'ignores unrelated query errors',
  )
})

console.log(`\n${passed} passed, ${failed} failed`)
process.exit(failed ? 1 : 0)
