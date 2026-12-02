import assert from 'node:assert/strict'
import { AsyncLocalStorage } from 'node:async_hooks'
import { readFileSync, writeFileSync } from 'node:fs'
import { gzipSync } from 'node:zlib'

// Only the private, patched binary emits this header. Match it to the exact
// client's latency sample even when concurrently completed responses reorder.
export function profile(engine, output) {
  const scope = new AsyncLocalStorage()
  const fetch = globalThis.fetch
  const samples = []
  let initialSyncs
  const snapshot = () => {
    const buffer = readFileSync(process.env.KV_BENCH_SYNC_COUNTER)
    return [0, 8, 16].map(offset => Number(buffer.readBigUInt64LE(offset)))
  }

  if (engine === 'reddb') {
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

  return {
    start() {
      if (engine === 'redis') initialSyncs = snapshot()
    },
    measure(index, increment) {
      return engine === 'reddb' ? scope.run(index, increment) : increment()
    },
    finish(latencyMs) {
      if (engine === 'redis') {
        const [calls, ns, failed] = snapshot().map((v, i) => v - initialSyncs[i])
        assert.ok(calls > 0 && ns > 0)
        assert.equal(failed, 0)
        writeFileSync(output, JSON.stringify({ ops: latencyMs.length, calls, ns, failed }))
        return
      }
      assert.equal(samples.length, latencyMs.length)
      const lines = ['client_ms,queue_ns,route_ns,kv_ns,key_wait_ns,publication_wait_ns,wal_ns,frame_sync_ns,superblock_sync_ns,frame_count,superblock_count']
      for (let i = 0; i < latencyMs.length; i++) {
        assert.ok(samples[i] && samples[i][2] > 0, 'missing KV sample')
        lines.push([latencyMs[i], ...samples[i]].join(','))
      }
      writeFileSync(output, gzipSync(lines.join('\n') + '\n'))
    },
  }
}
