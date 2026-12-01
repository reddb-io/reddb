// Run against a dedicated RedDB. Each arm writes its own keys with a TTL.
import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { performance } from 'node:perf_hooks'
import { connect as connectEmbedded } from '../../drivers/js/src/index.js'
import { connect as connectRemote } from '../../drivers/js-client/src/index.js'

const uri = process.env.KV_BENCH_URI ?? 'tmp://'
const remote = /^https?:\/\//.test(uri)
const db = remote
  ? await connectRemote(uri)
  : await connectEmbedded(uri, { binary: process.env.REDDB_BIN })
const ops = Number(process.env.KV_BENCH_OPS ?? 1150)
const rounds = Number(process.env.KV_BENCH_ROUNDS ?? 2)
const lanes = (process.env.KV_BENCH_CLIENTS ?? '1,8,32').split(',').map(Number)
const prefix = randomUUID()
const collection = 'sdk_incr_bench'
const kv = db.kv(collection)
const expireMs = 120_000

async function measure(arm, concurrency, pattern, round) {
  // The minute is fixed for each measurement so a rollover cannot change contention.
  const minute = Math.floor(Date.now() / 60_000)
  const keyFor = (user) => `${prefix}:${round}:${arm}:${concurrency}:${pattern}:${user}:${minute}`
  const keys = Array.from({ length: pattern === 'hot' ? 1 : concurrency }, (_, i) => keyFor(i))
  const samples = new Float64Array(ops)
  const counts = new Uint32Array(ops)
  const increment = arm === 'helper'
    ? (key) => kv.incr(key, { expireMs })
    : async (key) => (await db.query(`KV INCR ${collection}.'${key}' BY 1 EXPIRE ${expireMs} ms`)).rows[0].value

  // Warm the connection with separate counters so timed values start at 1.
  await Promise.all(Array.from({ length: concurrency }, (_, i) => increment(keyFor(`warm-${i}`))))
  const startedUnixMs = Date.now()
  const start = performance.now()
  await Promise.all(Array.from({ length: concurrency }, async (_, lane) => {
    const key = keys[lane % keys.length]
    for (let i = lane; i < ops; i += concurrency) {
      const t = performance.now()
      const count = await increment(key)
      samples[i] = performance.now() - t
      assert.ok(Number.isSafeInteger(count) && count > 0 && count <= ops)
      counts[i] = count
    }
  }))
  const elapsedMs = performance.now() - start

  // Check each key's whole sequence, including duplicates, gaps and quota decisions.
  let admitted = 0
  for (let k = 0; k < keys.length; k++) {
    const expected = Math.ceil((ops - k) / keys.length)
    const seen = new Uint8Array(expected + 1)
    for (let i = k; i < ops; i += keys.length) {
      const count = counts[i]
      assert.ok(count <= expected && seen[count] === 0)
      seen[count] = 1
      if (count <= 100) admitted++
    }
  }
  assert.equal(admitted, Math.min(ops, 100 * keys.length))
  samples.sort()
  console.log(JSON.stringify({
    transport: remote ? 'http' : 'embedded', arm, concurrency, pattern, round, ops,
    startedUnixMs, elapsedMs, opsPerSec: ops * 1000 / elapsedMs,
    p99Ms: samples[Math.ceil(ops * 0.99) - 1],
    admitted, rejected: ops - admitted,
  }))
}

try {
  assert.ok(Number.isSafeInteger(ops) && ops > 0 && ops <= 0xffffffff)
  assert.ok(Number.isSafeInteger(rounds) && rounds > 0)
  assert.ok(lanes.every(n => Number.isSafeInteger(n) && n >= 1 && n <= ops))
  await db.query(`CREATE KV IF NOT EXISTS ${collection}`)
  for (const concurrency of lanes) {
    for (const pattern of concurrency === 1 ? ['hot'] : ['hot', 'per-user']) {
      for (let round = 1; round <= rounds; round++) {
        const order = round % 2 === 1 ? ['rql', 'helper'] : ['helper', 'rql']
        for (const arm of order) await measure(arm, concurrency, pattern, round)
      }
    }
  }
} finally {
  await db.close()
}
