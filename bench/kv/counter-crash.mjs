// The parent kills the disposable RedDB process on the READY line, waits for
// this client to finish and invokes "read" against the reopened file.
import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { readFileSync, writeFileSync } from 'node:fs'
import { connect } from '@reddb-io/client'
import { Agent, setGlobalDispatcher } from 'undici'

const [action, url, file] = process.argv.slice(2)
const agent = new Agent({ connections: 32, pipelining: 1 })
setGlobalDispatcher(agent)
const db = await connect(url)
const kv = db.kv('rate_limits')
try {
  if (action === 'read') {
    const { key, highest, acknowledged, submitted } = JSON.parse(readFileSync(file, 'utf8'))
    const stored = await kv.get(key)
    assert.ok(Number.isSafeInteger(stored) && stored >= highest && stored <= submitted)
    console.log(JSON.stringify({ stored, highest, acknowledged, submitted }))
  } else {
    assert.equal(action, 'write')
    await db.query('CREATE KV IF NOT EXISTS rate_limits')
    const key = randomUUID()
    const seen = new Set()
    let submitted = 0, stop = false, highest = 0, failures = 0
    async function incr() {
      if (!process.env.KV_BENCH_COUNTER_URL) return kv.incr(key, { expireMs: 300000 })
      const r = await fetch(process.env.KV_BENCH_COUNTER_URL, { method: 'POST',
        body: JSON.stringify([{ op: 'incr', key, ttl: 300000 }]) })
      if (!r.ok) throw new Error(`HTTP ${r.status}`)
      return (await r.json())[0]
    }
    await Promise.all(Array.from({ length: 32 }, async () => {
      while (!stop && submitted < 100000) {
        submitted++
        let count
        try { count = await incr() } catch (error) {
          if (seen.size < 512) throw error
          failures++
          stop = true
          return
        }
        assert.ok(Number.isSafeInteger(count) && count > 0 && !seen.has(count))
        seen.add(count)
        highest = Math.max(highest, count)
        if (seen.size === 512) {
          assert.ok(submitted > seen.size)
          console.log('READY')
        }
      }
    }))
    assert.ok(failures > 0 && seen.size + failures === submitted && highest <= submitted)
    writeFileSync(file, JSON.stringify({ key, highest, acknowledged: seen.size, submitted }))
  }
} finally {
  await db.close()
  await agent.close()
}
