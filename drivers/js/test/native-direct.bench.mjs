import { performance } from 'node:perf_hooks'
import { connect } from '../src/index.js'
import { resolveNativeAddon } from '../src/native-engine.js'
const ITERATIONS = Number(process.env.BENCH_ITERATIONS ?? 1_000)
const ROWS = Number(process.env.BENCH_ROWS ?? 1_000)
const CONCURRENCY = Number(process.env.BENCH_CONCURRENCY ?? 32)
const addon = resolveNativeAddon()
if (!addon) {
  console.error('ERROR: no reddb.node found. Build drivers/node and set REDDB_NATIVE_ADDON=/path/to/reddb.node')
  process.exit(1)
}
function fmt(label, count, elapsedMs, baselineMs) {
  const opsSec = (count / elapsedMs) * 1000
  const usPerOp = (elapsedMs * 1000) / count
  const speedup = baselineMs ? `${(baselineMs / elapsedMs).toFixed(2)}x` : '1.00x (baseline)'
  console.log(
    `${label.padEnd(42)} | ${elapsedMs.toFixed(2).padStart(8)} ms | ${usPerOp.toFixed(1).padStart(7)} us/op | ${Math.round(opsSec).toLocaleString().padStart(10)} ops/s | ${speedup}`,
  )
}
async function runBench() {
  const db = await connect('memory://')
  try {
    db.querySync(
      'CREATE TABLE bench_users (id INTEGER PRIMARY KEY, name TEXT, email TEXT, score FLOAT, active BOOLEAN)',
    )
    const ins = db.prepare(
      'INSERT INTO bench_users (id, name, email, score, active) VALUES ($1, $2, $3, $4, $5)',
    )
    for (let i = 1; i <= ROWS; i++) {
      ins.executeSync(i, `User ${i}`, `user${i}@example.com`, i * 1.25, i % 2 === 0)
    }
    ins.close()
    const pointSql = 'SELECT id, name, email, score, active FROM bench_users WHERE id = $1'
    const scanSql = 'SELECT id, name, email, score, active FROM bench_users WHERE id <= $1 ORDER BY id LIMIT 25'
    for (let i = 1; i <= 50; i++) {
      await db.client.call('query', { sql: pointSql, params: [i] })
      await db.query(pointSql, i)
      db.querySync(pointSql, i)
    }
    console.log(`\nRedDB Node N-API Microbenchmark (iterations=${ITERATIONS}, rows=${ROWS}, concurrency=${CONCURRENCY})`)
    console.log(`Addon: ${addon}\n`)
    console.log('--- Point Lookup (SELECT ... WHERE id = $1) ---')
    let t0 = performance.now()
    for (let i = 0; i < ITERATIONS; i++) {
      const id = (i % ROWS) + 1
      const r = await db.client.call('query', { sql: pointSql, params: [id] })
      if (r.rows.length !== 1) throw new Error('unexpected row count')
    }
    const legacyPointMs = performance.now() - t0
    fmt('1. Legacy JSON-RPC call("query")', ITERATIONS, legacyPointMs, null)
    t0 = performance.now()
    for (let i = 0; i < ITERATIONS; i++) {
      const id = (i % ROWS) + 1
      const r = await db.query(pointSql, id)
      if (r.rows.length !== 1) throw new Error('unexpected row count')
    }
    const directAsyncSeqMs = performance.now() - t0
    fmt('2. Direct binary queryDirect (seq)', ITERATIONS, directAsyncSeqMs, legacyPointMs)
    t0 = performance.now()
    for (let start = 0; start < ITERATIONS; start += CONCURRENCY) {
      const end = Math.min(start + CONCURRENCY, ITERATIONS)
      const batch = []
      for (let i = start; i < end; i++) {
        batch.push(db.query(pointSql, (i % ROWS) + 1))
      }
      const results = await Promise.all(batch)
      if (results[0].rows.length !== 1) throw new Error('unexpected row count')
    }
    const directAsyncConcMs = performance.now() - t0
    fmt(`3. Direct binary queryDirect (conc=${CONCURRENCY})`, ITERATIONS, directAsyncConcMs, legacyPointMs)
    t0 = performance.now()
    for (let i = 0; i < ITERATIONS; i++) {
      const id = (i % ROWS) + 1
      const r = db.querySync(pointSql, id)
      if (r.rows.length !== 1) throw new Error('unexpected row count')
    }
    const directSyncMs = performance.now() - t0
    fmt('4. Direct binary queryDirectSync', ITERATIONS, directSyncMs, legacyPointMs)
    const stmt = db.prepare(pointSql)
    t0 = performance.now()
    for (let i = 0; i < ITERATIONS; i++) {
      const id = (i % ROWS) + 1
      const r = stmt.executeSync(id)
      if (r.rows.length !== 1) throw new Error('unexpected row count')
    }
    const preparedSyncMs = performance.now() - t0
    stmt.close()
    fmt('5. Prepared binary executePreparedSync', ITERATIONS, preparedSyncMs, legacyPointMs)
    console.log('\n--- 25-Row Scan (SELECT ... LIMIT 25) ---')
    t0 = performance.now()
    for (let i = 0; i < ITERATIONS; i++) {
      const r = await db.client.call('query', { sql: scanSql, params: [25] })
      if (r.rows.length !== 25) throw new Error('unexpected scan count')
    }
    const legacyScanMs = performance.now() - t0
    fmt('1. Legacy JSON-RPC 25-row scan', ITERATIONS, legacyScanMs, null)
    t0 = performance.now()
    for (let i = 0; i < ITERATIONS; i++) {
      const r = await db.query(scanSql, 25)
      if (r.rows.length !== 25) throw new Error('unexpected scan count')
    }
    const directScanAsyncMs = performance.now() - t0
    fmt('2. Direct binary queryDirect 25-row', ITERATIONS, directScanAsyncMs, legacyScanMs)
    t0 = performance.now()
    for (let i = 0; i < ITERATIONS; i++) {
      const r = db.querySync(scanSql, 25)
      if (r.rows.length !== 25) throw new Error('unexpected scan count')
    }
    const directScanSyncMs = performance.now() - t0
    fmt('3. Direct binary queryDirectSync 25-row', ITERATIONS, directScanSyncMs, legacyScanMs)

    console.log('\n--- Prepared ordered page (25 rows) ---')
    const page = db.prepare(
      'SELECT id, name, score FROM bench_users WHERE id >= $1 ORDER BY id LIMIT 25',
    )
    const pageSize = Math.min(25, ROWS)
    t0 = performance.now()
    for (let i = 0; i < ITERATIONS; i++) {
      const first = 1 + (i % (ROWS - pageSize + 1))
      const rows = page.allSync(first)
      if (rows.length !== pageSize || rows.at(-1).id !== first + pageSize - 1) {
        throw new Error('incorrect ordered page')
      }
    }
    fmt('Prepared allSync', ITERATIONS, performance.now() - t0, null)
    page.close()

    console.log('\n--- Prepared inserts including commit ---')
    const batchSize = Math.min(1_000, ROWS)
    const rows = Array.from({ length: batchSize }, (_, id) => [id, `User ${id}`, id * 10, 'west'])
    let loopMs
    for (const table of ['loop_writes', 'batch_writes']) {
      db.querySync(
        `CREATE TABLE ${table} (id INTEGER PRIMARY KEY, name TEXT, amount INTEGER, region TEXT)`,
      )
      const put = db.prepare(
        `INSERT INTO ${table} (id, name, amount, region) VALUES ($1, $2, $3, $4)`,
      )
      const loop = table === 'loop_writes'
      t0 = performance.now()
      const count = loop
        ? db.transactionSync(() => {
            let total = 0
            for (const row of rows) total += put.runSync(row).changes
            return total
          })
        : put.runManySync(rows).changes
      const elapsed = performance.now() - t0
      if (count !== batchSize) throw new Error('incorrect batch count')
      fmt(loop ? 'transactionSync + runSync' : 'runManySync', count, elapsed, loopMs)
      if (loop) loopMs = elapsed
      put.close()
    }
  } finally {
    await db.close()
  }
}
await runBench()
