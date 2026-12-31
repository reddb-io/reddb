import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { setTimeout as sleep } from 'node:timers/promises'
import { KvClient } from '../../drivers/js-client/src/kv.js'
import { connectRedwire } from '../../drivers/js-client/src/redwire.js'

const scenarios = { replication, transaction, disconnect, readiness }
const [scenario, host, wire, other, seconds, ...extra] = process.argv.slice(2)
const port = Number(wire)
const secondPort = Number(other)
const duration = Number(seconds ?? 30) * 1000
const validPort = n => Number.isInteger(n) && n > 0 && n <= 65535
if (!Object.hasOwn(scenarios, scenario)
    || !host?.trim() || !validPort(port) || extra.length
    || (scenario === 'transaction' ? other !== undefined : !validPort(secondPort) || secondPort === port)
    || (seconds !== undefined && (scenario === 'readiness' || !/^\d+$/.test(seconds)))
    || !Number.isSafeInteger(duration)) {
  console.error(`Use a disposable cluster. Run node tests/system/redwire-recovery.mjs with one of:
  replication HOST PRIMARY_PORT REPLICA_PORT [WAIT_SECONDS]
  transaction HOST WIRE_PORT
  disconnect  HOST WIRE_PORT HTTP_PORT [RUN_SECONDS]
  readiness   HOST WIRE_PORT HTTP_PORT`)
  process.exit(1)
}

const key = `recovery:${randomUUID()}`
async function session(wirePort, run) {
  const client = await connectRedwire({
    host, port: wirePort, clientName: `recovery-${scenario}`, signal: AbortSignal.timeout(10_000),
  })
  client.socket.setTimeout(10_000, () => client.socket.destroy(new Error('RedWire stalled')))
  try {
    return await run(new KvClient(client), client)
  } finally {
    if (!client.socket.destroyed) await client.close()
  }
}

async function replication() {
  const marker = randomUUID()
  await session(port, async kv => {
    await kv.put(key, marker)
    assert.equal(await kv.get(key), marker, 'primary readback')
  })
  const deadline = Date.now() + duration
  for (;;) {
    const value = await session(secondPort, kv => kv.get(key))
    if (value === marker) return
    const remaining = deadline - Date.now()
    assert(remaining > 0, `replica did not converge for ${key} (read ${value})`)
    await sleep(Math.min(2000, remaining))
  }
}

async function transaction() {
  await session(port, async (kv, client) => {
    await client.call('query', { sql: 'BEGIN' })
    await kv.put(key, 'uncommitted')
    client.socket.destroy()
  })
  await session(port, async kv => {
    assert.equal(await kv.get(key), null, 'abandoned write became visible')
    await kv.put(key, 'recovered')
    assert.equal(await kv.get(key), 'recovered')
  })
  await session(port, async (_, client) => {
    await client.call('query', { sql: 'BEGIN' })
    await session(port, kv => kv.put(`${key}:independent`, 'ok'))
    client.socket.destroy()
  })
}

async function ready() {
  const response = await fetch(`http://${host}:${secondPort}/health/ready`, {
    signal: AbortSignal.timeout(5000),
  })
  await response.body?.cancel()
  return response.status
}

async function disconnect() {
  assert.equal(await ready(), 200, 'initial readiness')
  const deadline = Date.now() + duration
  let rounds = 0
  do {
    await Promise.all([
      ...[1, 2, 3].map(id => session(port, async (kv, client) => {
        await client.call('query', { sql: 'BEGIN' })
        for (let i = 0; i < 25; i++) await kv.put(`${key}:${id}`, i)
        client.socket.destroy()
      })),
      session(port, async (kv, client) => {
        kv.put(`${key}:interrupt`, rounds).catch(() => {})
        await sleep(1)
        client.socket.destroy()
      }),
      session(port, async kv => {
        await kv.put(key, 'ok')
        assert.equal(await kv.get(key), 'ok')
      }),
    ])
    rounds++
    await sleep(150)
  } while (Date.now() < deadline)
  assert.equal(await ready(), 200, 'readiness after disconnects')
  await session(port, (_, client) => client.call('query', { sql: 'SELECT 1' }))
  console.log(`${rounds} rounds completed`)
}

async function readiness() {
  assert.equal(await ready(), 200, 'initial readiness')
  const payload = 'x'.repeat(64 * 1024)
  await Promise.all(Array.from({ length: 8 }, () => session(port, async (kv, client) => {
    for (let i = 0; i < 4; i++) kv.put(`${key}:${i}`, payload).catch(() => {})
    client.socket.destroy()
  })))
  const deadline = Date.now() + 60_000
  while (Date.now() < deadline) {
    await sleep(3000)
    if (await ready() === 503) return
  }
  throw new Error('Readiness did not report HTTP 503 within 60 seconds')
}

await scenarios[scenario]()
console.log(`${scenario} passed`)
