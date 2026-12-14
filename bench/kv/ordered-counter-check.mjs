import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { performance } from 'node:perf_hooks'
import { setTimeout as sleep } from 'node:timers/promises'

const url = process.argv[2]
const key = randomUUID()
const call = async commands => {
  const r = await fetch(url, { method: 'POST', body: JSON.stringify(commands) })
  assert.ok(r.ok, `fixture failed with HTTP ${r.status}`)
  return r.json()
}
const incr = (ttl = 120000) => ({ key, op: 'incr', ttl })
const get = { key, op: 'get' }
const put = value => ({ key, op: 'put', value, ttl: 120000 })
const stats = async () => (await fetch(new URL('/stats', url))).json()
const before = await stats()
const result = await call([put(98), incr(), incr(), get, incr(), put(10),
  incr(), get, { key, op: 'delete' }, get, incr(), incr(1000), get])
assert.deepEqual(result, [true, 99, 100, 100, 101, true, 11, 11, 1, null, 1, 2, 2])
const expiryStart = performance.now()
const after = await stats()
assert.equal(after.increments - before.increments, 6)
assert.equal(after.backendIncrements - before.backendIncrements, 5)
while ((await call([get]))[0] !== null) {
  assert.ok(performance.now() - expiryStart < 10000, 'shortened counter TTL did not expire')
  await sleep(100)
}
const firstExpiredReadMs = Math.round(performance.now() - expiryStart)
assert.deepEqual(await call([get, incr()]), [null, 1])
console.log(JSON.stringify({ interleaved: true, distinctExpiry: true, expiredUpsert: true,
  firstExpiredReadMs }))
