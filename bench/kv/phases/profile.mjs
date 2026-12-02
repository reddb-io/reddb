import assert from 'node:assert/strict'
import { AsyncLocalStorage } from 'node:async_hooks'
import { readFileSync, writeFileSync } from 'node:fs'
import { gzipSync } from 'node:zlib'

// Only the private, patched binary emits this header. Match it to the exact
// client's latency sample even when concurrently completed responses reorder.
export function profile(engine, output) {
  const syncOnly = engine === 'redis' || process.env.KV_BENCH_SYNC_ONLY === '1'
  const scope = new AsyncLocalStorage()
  const fetch = globalThis.fetch
  const samples = []
  let initialSyncs
  let clientLatencies
  let failed = false
  const unavailable = new Map()
  const snapshot = () => {
    const buffer = readFileSync(process.env.KV_BENCH_SYNC_COUNTER)
    return [0, 8, 16].map(offset => Number(buffer.readBigUInt64LE(offset)))
  }

  if (!syncOnly) {
    globalThis.fetch = async (...args) => {
      const index = scope.getStore()
      const response = await fetch(...args)
      // The SDK can also refresh its topology during this call. Its latency
      // stays in client_ms, but only the counter response supplies KV spans.
      if (index !== undefined && response.ok && args[1]?.method === 'POST'
          && new URL(args[0]).pathname === '/query') {
        const header = response.headers.get('x-reddb-kv-phases')
        assert.ok(header, 'run the benchmark-only instrumented v1.46.0 binary')
        assert.equal(samples[index], undefined)
        const phases = header.split(',').map(Number)
        assert.equal(phases.length, 10)
        assert.ok(phases.every(n => Number.isSafeInteger(n) && n >= 0))
        samples[index] = phases
      }
      return response
    }
  }

  function writeTrace(path, latencyMs, complete) {
    const lines = ['client_ms,queue_ns,route_ns,kv_ns,key_wait_ns,publication_wait_ns,wal_ns,frame_sync_ns,superblock_sync_ns,frame_count,superblock_count']
    for (let i = 0; i < latencyMs.length; i++) {
      if (unavailable.has(i)) continue
      if (!complete && (!samples[i] || latencyMs[i] === 0)) continue
      assert.ok(samples[i] && samples[i][2] > 0, 'missing KV sample')
      lines.push([latencyMs[i], ...samples[i]].join(','))
    }
    writeFileSync(path, gzipSync(lines.join('\n') + '\n'))
  }

  return {
    start(latencyMs) {
      clientLatencies = latencyMs
      if (syncOnly) initialSyncs = snapshot()
    },
    measure(index, increment) {
      if (engine === 'redis') return increment()
      const pending = syncOnly ? increment() : scope.run(index, increment)
      return pending.catch(error => {
        if (process.env.KV_BENCH_OBSERVE_503 === '1' && error.data?.status === 503) {
          unavailable.set(index, { index, code: error.code, stage: error.data.stage,
            execution: error.data.execution, deadlineMs: error.data.limit })
          return null
        }
        if (!failed && !syncOnly) {
          failed = true
          writeTrace(output + '.partial.gz', clientLatencies, false)
          writeFileSync(output + '.error.json', JSON.stringify({
            index, code: error.code, status: error.data?.status,
            stage: error.data?.stage, execution: error.data?.execution,
          }))
        }
        throw error
      })
    },
    finish(latencyMs) {
      if (syncOnly) {
        const [calls, ns, failed] = snapshot().map((v, i) => v - initialSyncs[i])
        assert.ok(calls > 0 && ns > 0)
        assert.equal(failed, 0)
        writeFileSync(output, JSON.stringify({ ops: latencyMs.length, calls, ns, failed }))
      } else {
        writeTrace(output, latencyMs, true)
      }
      if (unavailable.size > 0) {
        const errors = Array.from(unavailable.values(), row => ({
          ...row, clientMs: latencyMs[row.index],
        }))
        writeFileSync(output + '.unavailable.json', JSON.stringify(errors))
      }
    },
  }
}
