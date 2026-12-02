// Run inside a dedicated client against a fresh RedDB or Redis instance.
import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { readFileSync, writeFileSync } from 'node:fs'
import { performance } from 'node:perf_hooks'
import { setTimeout as sleep } from 'node:timers/promises'
import { connect } from '@reddb-io/client'
import { createClient } from 'redis'
import { Agent, setGlobalDispatcher } from 'undici'

const [engine, url, mode, tokenArg, opsArg, roundArg] = process.argv.slice(2)
assert.ok(['reddb', 'redis'].includes(engine))
assert.ok(['load', 'replay', 'clock', 'recover'].includes(mode))
const tokens = Number(tokenArg)
const ops = Number(opsArg)
const round = Number(roundArg)
const workers = Number(process.env.KV_BENCH_WORKERS ?? 32)
assert.ok(Number.isSafeInteger(workers) && workers >= 1 && workers <= 64)
const limit = 100
const ttl = 120_000
const prefix = randomUUID()
const lua = "local n = redis.call('INCR', KEYS[1]); redis.call('PEXPIRE', KEYS[1], ARGV[1]); return n"

async function open() {
  if (engine === 'reddb') {
    const agent = new Agent({ connections: workers, pipelining: 1 })
    setGlobalDispatcher(agent)
    const frontend = process.env.KV_BENCH_COUNTER_URL
    if (frontend && mode !== 'recover') {
      const call = async command => {
        const response = await fetch(frontend, { method: 'POST', body: JSON.stringify([command]) })
        const result = await response.json()
        if (!response.ok) throw Object.assign(new Error(result.message), result)
        return result[0]
      }
      return { incr: (_lane, key, ttl) => call({ op: 'incr', key, ttl }),
        get: key => call({ op: 'get', key }), close: () => agent.close() }
    }
    const db = await connect(url)
    if (mode !== 'recover') await db.query('CREATE KV IF NOT EXISTS rate_limits')
    const kv = db.kv('rate_limits')
    return {
      incr: (_lane, key, expires) => kv.incr(key, { expireMs: expires }),
      get: key => kv.get(key),
      close: async () => { await db.close(); await agent.close() },
    }
  }
  const sockets = Array.from({ length: workers }, () => createClient({
    url, disableOfflineQueue: true, socket: { reconnectStrategy: false },
  }))
  await Promise.all(sockets.map(s => s.connect()))
  const sha = await sockets[0].scriptLoad(lua)
  return {
    incr: (lane, key, expires) => sockets[lane].evalSha(sha, {
      keys: [key], arguments: [String(expires)],
    }),
    get: async key => {
      const value = await sockets[0].get(key)
      return value === null ? null : Number(value)
    },
    close: () => Promise.all(sockets.map(s => s.close())),
  }
}

function windowKey(token, timeMs) {
  return `${prefix}:${token}:${Math.floor(timeMs / 60_000)}`
}

async function load(store) {
  assert.ok(Number.isSafeInteger(tokens) && tokens > 0 && tokens <= ops)
  assert.ok(Number.isSafeInteger(ops) && ops >= workers)
  // The replay control assigns identical arrival times within one logical minute.
  const replayStart = Math.floor(Date.now() / 60_000) * 60_000
  const counts = new Uint32Array(ops)
  const allowed = new Uint8Array(ops)
  const latencyMs = new Float64Array(ops)
  const requestTimes = new Float64Array(ops)
  const profileFile = process.env.KV_BENCH_PROFILE
  const phases = profileFile && (await import('./phases/profile.mjs')).profile(engine, profileFile)
  await Promise.all(Array.from({ length: workers }, async (_, lane) => {
    for (let i = 0; i < 16; i++) {
      assert.equal(await store.incr(lane, windowKey(`warm-${lane}`, replayStart), ttl), i + 1)
    }
  }))
  let next = 0
  phases?.start(latencyMs)
  const start = performance.now()
  await Promise.all(Array.from({ length: workers }, async (_, lane) => {
    while (next < ops) {
      const i = next++
      const begin = performance.now()
      const token = i % tokens
      const requestTime = mode === 'replay' ? replayStart + Math.floor(i * 60_000 / ops) : Date.now()
      requestTimes[i] = requestTime
      const key = windowKey(token, requestTime)
      const n = phases ? await phases.measure(i, () => store.incr(lane, key, ttl))
        : await store.incr(lane, key, ttl)
      // The diagnostic observer records HTTP 503 separately. Its write
      // outcome is unknown and the client never retries the increment.
      if (phases && n === null) {
        latencyMs[i] = performance.now() - begin
        continue
      }
      allowed[i] = Number(n <= limit)
      latencyMs[i] = performance.now() - begin
      assert.ok(Number.isSafeInteger(n) && n > 0 && n <= ops)
      counts[i] = n
    }
  }))
  const elapsedMs = performance.now() - start
  phases?.finish(latencyMs)
  const windows = new Map()
  for (let i = 0; i < ops; i++) {
    const token = i % tokens
    const minute = Math.floor(requestTimes[i] / 60_000)
    if (!windows.has(minute)) windows.set(minute, new Map())
    const groups = windows.get(minute)
    if (!groups.has(token)) groups.set(token, { values: [], admitted: 0, errors: 0, lastStart: 0 })
    const group = groups.get(token)
    if (counts[i] > 0) group.values.push(counts[i])
    else group.errors++
    group.admitted += allowed[i]
    group.lastStart = Math.max(group.lastStart, requestTimes[i])
  }
  const perMinute = []
  const ledger = process.env.KV_BENCH_RECOVERY_LEDGER
  if (ledger) assert.equal(mode, 'replay', 'recovery checks use one fixed minute')
  const expected = []
  let verifiedStored = 0
  for (const [minute, groups] of windows) {
    let attempts = 0, admissions = 0, maxAdmitted = 0, errors = 0
    for (const [token, group] of groups) {
      group.values.sort((a, b) => a - b)
      const total = group.values.length + group.errors
      if (group.errors === 0) {
        for (let i = 0; i < group.values.length; i++) assert.equal(group.values[i], i + 1)
        assert.equal(group.admitted, Math.min(limit, total))
      } else {
        // A timed-out mutation might commit. Each gap must be explainable by
        // an unconfirmed call and every confirmed count must be unique.
        assert.equal(new Set(group.values).size, group.values.length)
        assert.ok((group.values.at(-1) ?? 0) <= total)
        assert.ok(group.admitted <= Math.min(limit, total))
        assert.ok(group.admitted >= Math.min(limit, total) - group.errors)
      }
      // Counters in older real windows may already have expired before readback.
      if (mode === 'replay' || Date.now() - group.lastStart < ttl - 2000) {
        const stored = await store.get(windowKey(token, minute * 60_000))
        if (!group.errors) assert.equal(stored, total)
        else assert.ok((stored ?? 0) >= (group.values.at(-1) ?? 0) && (stored ?? 0) <= total)
        if (ledger) expected.push({ key: windowKey(token, minute * 60_000), stored,
          acknowledged: group.values.length, unconfirmed: group.errors })
        verifiedStored++
      }
      attempts += total
      errors += group.errors
      admissions += group.admitted
      maxAdmitted = Math.max(maxAdmitted, group.admitted)
    }
    perMinute.push({ minute, tokens: groups.size, attempts, allowed: admissions, maxAdmitted,
      ...(errors ? { errors } : {}) })
  }
  latencyMs.sort()
  if (ledger) writeFileSync(ledger, JSON.stringify(expected))
  const admissions = perMinute.reduce((sum, row) => sum + row.allowed, 0)
  const errors = perMinute.reduce((sum, row) => sum + (row.errors ?? 0), 0)
  return { engine, mode, round, tokens, workers, ops, elapsedMs, opsPerSec: ops * 1000 / elapsedMs,
    p99Ms: latencyMs[Math.ceil(0.99 * ops) - 1], allowed: admissions, blocked: ops - admissions - errors,
    errors, verifiedStored, perMinute }
}

async function checkClock(store) {
  // Leave enough time to issue and verify 101 calls before the real minute changes.
  if (Date.now() % 60_000 > 45_000) await sleep(60_000 - Date.now() % 60_000 + 20)
  const first = windowKey('clock', Date.now())
  for (let i = 1; i <= 101; i++) {
    const key = windowKey('clock', Date.now())
    assert.equal(key, first, 'setup crossed the minute boundary')
    assert.equal(await store.incr(0, key, ttl), i)
  }
  await sleep(60_000 - Date.now() % 60_000 + 20)
  const second = windowKey('clock', Date.now())
  assert.notEqual(second, first)
  assert.equal(await store.incr(0, second, ttl), 1)
  assert.equal(await store.get(first), 101)
  // Observe expiry and the upsert from zero without waiting two extra minutes.
  const short = windowKey('expiry', Date.now())
  assert.equal(await store.incr(0, short, 1000), 1)
  const deadline = performance.now() + 10_000
  while (await store.get(short) !== null) {
    assert.ok(performance.now() < deadline, 'counter did not expire')
    await sleep(100)
  }
  assert.equal(await store.incr(0, short, 1000), 1)
  return { engine, realMinuteReset: true, priorCount: 101, nextCount: 1, ttlExpiry: true }
}

const store = await open()
try {
  if (mode === 'recover') {
    const entries = JSON.parse(readFileSync(process.env.KV_BENCH_RECOVERY_LEDGER, 'utf8'))
    assert.equal(entries.length, tokens)
    for (const entry of entries) assert.equal(await store.get(entry.key), entry.stored)
    console.log(JSON.stringify({ keys: entries.length,
      acknowledged: entries.reduce((sum, entry) => sum + entry.acknowledged, 0) }))
  } else {
    console.log(JSON.stringify(mode === 'clock' ? await checkClock(store) : await load(store)))
  }
} finally {
  await store.close()
}
