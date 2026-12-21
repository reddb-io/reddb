/**
 * B-118d unified smart routing, strict read-only mode, 16,384-slot BLAKE3
 * parity, sharded `/cluster/topology` + `hot_mirror_replicas`, `0x31`
 * `MovedRedirect`, and `auto` -> `single-endpoint` degradation tests.
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createServer as createHttpServer } from 'node:http'
import { createServer as createTcpServer } from 'node:net'
import { once } from 'node:events'

import {
  connect,
  RedDBError,
  HASH_SLOT_COUNT,
  HASH_SLOT_GOLDEN_VECTORS,
  hashShardKeyToSlot,
  hashShardKeyToRangeKey,
} from '../src/index.js'
import { Features, MessageKind } from '../src/redwire-core.js'
import { resolveRoutingOptions } from '../src/core/routing.js'

const encodeStr = (s) => {
  const b = Buffer.from(s, 'utf8')
  const len = Buffer.alloc(4)
  len.writeUInt32LE(b.length)
  return Buffer.concat([len, b])
}

function encodeTopologyV1(primary, replicas) {
  const epoch = Buffer.alloc(8)
  const count = Buffer.alloc(4)
  count.writeUInt32LE(replicas.length)
  const parts = [epoch, encodeStr(primary), encodeStr(''), count]
  for (const r of replicas) {
    const lag = Buffer.alloc(4)
    lag.writeUInt32LE(r.lagMs ?? 0)
    parts.push(
      encodeStr(r.addr),
      encodeStr(r.region ?? ''),
      Buffer.from([r.healthy ? 1 : 0]),
      lag,
      epoch,
    )
  }
  for (const r of replicas) {
    parts.push(Buffer.from([r.rebootstrapping ? 1 : 0]))
  }
  const body = Buffer.concat(parts)
  const hdr = Buffer.alloc(5)
  hdr[0] = 1
  hdr.writeUInt32LE(body.length, 1)
  return Buffer.concat([hdr, body])
}

function encodeRedWireFrame(kind, corr, payload) {
  const buf = Buffer.isBuffer(payload) ? payload : Buffer.from(payload ?? '', 'utf8')
  const out = Buffer.alloc(16 + buf.length)
  out.writeUInt32LE(out.length, 0)
  out[4] = kind
  out[5] = 0
  out.writeUInt16LE(0, 6)
  out.writeBigUInt64LE(corr, 8)
  buf.copy(out, 16)
  return out
}

async function startMockRedWirePeer(label, handlers = {}) {
  const sockets = new Set()
  const hellos = []
  const queries = []
  const server = createTcpServer((socket) => {
    sockets.add(socket)
    socket.on('close', () => sockets.delete(socket))
    socket.on('error', () => {})
    let input = Buffer.alloc(0)
    let preamble = false
    socket.on('data', (chunk) => {
      input = Buffer.concat([input, chunk])
      if (!preamble) {
        if (input.length < 2) return
        input = input.subarray(2)
        preamble = true
      }
      while (input.length >= 16) {
        const length = input.readUInt32LE(0)
        if (input.length < length) return
        const req = input.subarray(0, length)
        input = input.subarray(length)
        const kind = req[4]
        const corr = req.readBigUInt64LE(8)
        const payload = req.subarray(16)
        if (kind === MessageKind.Bye) {
          socket.end()
          return
        }
        if (kind === MessageKind.Hello) {
          hellos.push(JSON.parse(payload.toString('utf8')))
          const features = Features.PARAMS | Features.TOPOLOGY | Features.READ_ONLY
          socket.write(encodeRedWireFrame(
            MessageKind.HelloAck,
            corr,
            JSON.stringify({ auth: 'anonymous', features }),
          ))
          continue
        }
        if (kind === MessageKind.AuthResponse) {
          const features = Features.PARAMS | Features.TOPOLOGY | Features.READ_ONLY
          socket.write(encodeRedWireFrame(
            MessageKind.AuthOk,
            corr,
            JSON.stringify({ features }),
          ))
          continue
        }
        if (kind === MessageKind.Topology) {
          const topo = handlers.topology?.()
          if (topo) {
            socket.write(encodeRedWireFrame(MessageKind.Result, corr, topo))
          } else {
            socket.write(encodeRedWireFrame(MessageKind.Error, corr, 'no topology'))
          }
          continue
        }
        if (kind === MessageKind.QueryWithParams || kind === MessageKind.Query) {
          const sql = kind === MessageKind.QueryWithParams
            ? payload.subarray(4, 4 + payload.readUInt32LE(0)).toString('utf8')
            : payload.toString('utf8')
          queries.push(sql)
          if (handlers.onQuery) {
            const custom = handlers.onQuery({ sql, corr, socket, label })
            if (custom === 'DROP') {
              socket.destroy()
              return
            }
            if (custom) {
              socket.write(custom)
              continue
            }
          }
          socket.write(encodeRedWireFrame(
            MessageKind.Result,
            corr,
            JSON.stringify({ ok: true, statement: 'SELECT', affected: 0, columns: ['peer'], rows: [{ peer: label }] }),
          ))
          continue
        }
      }
    })
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  const { port } = server.address()
  return {
    port,
    hostPort: `127.0.0.1:${port}`,
    redAddr: `red://127.0.0.1:${port}`,
    hellos,
    queries,
    close: async () => {
      for (const s of sockets) s.destroy()
      await new Promise((r) => server.close(r))
    },
  }
}

async function startMockHttpServer(handler) {
  const requests = []
  const server = createHttpServer((req, res) => {
    let body = ''
    req.on('data', (c) => { body += c })
    req.on('end', async () => {
      requests.push({ method: req.method, url: req.url, headers: { ...req.headers }, body })
      try {
        const out = await handler(req, body)
        res.statusCode = out?.status ?? 200
        res.setHeader('content-type', 'application/json')
        res.end(JSON.stringify(out?.body ?? out))
      } catch (err) {
        res.statusCode = 500
        res.setHeader('content-type', 'application/json')
        res.end(JSON.stringify({ ok: false, error: String(err.message || err) }))
      }
    })
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  const { port } = server.address()
  return {
    port,
    baseUrl: `http://127.0.0.1:${port}`,
    requests,
    close: () => new Promise((r) => server.close(r)),
  }
}

// ---------------------------------------------------------------------------
// 1. Canonical 16,384-slot BLAKE3 golden vector parity
// ---------------------------------------------------------------------------

test('b118d: BLAKE3 hashShardKeyToSlot matches all 9 canonical golden vectors', () => {
  assert.equal(HASH_SLOT_COUNT, 16384)
  assert.equal(HASH_SLOT_GOLDEN_VECTORS.length, 9)
  for (const [keyBytes, expectedSlot] of HASH_SLOT_GOLDEN_VECTORS) {
    const actual = hashShardKeyToSlot(keyBytes)
    assert.equal(actual, expectedSlot, `slot mismatch for len=${keyBytes.length}`)
    const rangeKey = hashShardKeyToRangeKey(keyBytes)
    assert.equal(rangeKey.length, 2)
    assert.equal((rangeKey[0] << 8) | rangeKey[1], expectedSlot)
  }
  // String inputs match UTF-8 bytes
  assert.equal(hashShardKeyToSlot('tenant-1'), 14328)
  assert.equal(hashShardKeyToSlot('café'), 6232)
})

// ---------------------------------------------------------------------------
// 2. URI & option validation fails closed
// ---------------------------------------------------------------------------

test('b118d: invalid mode, routing, maxLagMs, allowPrimaryFallback, and TLS downgrade fail closed', () => {
  assert.throws(
    () => resolveRoutingOptions(new URLSearchParams('mode=invalid'), {}, 'red'),
    (err) => err instanceof RedDBError && err.code === 'INVALID_ROUTING_OPTION',
  )
  assert.throws(
    () => resolveRoutingOptions(new URLSearchParams('routing=bogus'), {}, 'red'),
    (err) => err instanceof RedDBError && err.code === 'INVALID_ROUTING_OPTION',
  )
  assert.throws(
    () => resolveRoutingOptions(new URLSearchParams('maxLagMs=-5'), {}, 'red'),
    (err) => err instanceof RedDBError && err.code === 'INVALID_ROUTING_OPTION',
  )
  assert.throws(
    () => resolveRoutingOptions(new URLSearchParams('allowPrimaryFallback=maybe'), {}, 'red'),
    (err) => err instanceof RedDBError && err.code === 'INVALID_ROUTING_OPTION',
  )
  assert.throws(
    () => resolveRoutingOptions(
      new URLSearchParams('clusterHttpSeed=http://127.0.0.1:5000'),
      {},
      'reds',
    ),
    (err) => err instanceof RedDBError && err.code === 'INVALID_ROUTING_OPTION',
  )
  const roDefault = resolveRoutingOptions(new URLSearchParams('mode=read-only'), {}, 'red')
  assert.equal(roDefault.mode, 'read-only')
  assert.equal(roDefault.allowPrimaryFallback, false)
  const rwDefault = resolveRoutingOptions(new URLSearchParams('mode=read-write'), {}, 'red')
  assert.equal(rwDefault.mode, 'read-write')
  assert.equal(rwDefault.allowPrimaryFallback, true)
})

// ---------------------------------------------------------------------------
// 3. RedWire strict ReadOnly: Hello.read_only + FEATURE_READ_ONLY + zero
//    silent primary fallback by default + explicit allowPrimaryFallback=true
// ---------------------------------------------------------------------------

test('b118d: RedWire mode=read-only sends Hello.read_only, routes reads to replica, and never falls back to primary unless opted in', async () => {
  let replicaHealthy = true
  let primaryAddr = ''
  let replicaAddr = ''

  const primary = await startMockRedWirePeer('primary', {
    topology: () => encodeTopologyV1(primaryAddr, [
      { addr: replicaAddr, healthy: replicaHealthy, lagMs: 12 },
    ]),
  })
  const replica = await startMockRedWirePeer('replica', {
    topology: () => encodeTopologyV1(primaryAddr, [
      { addr: replicaAddr, healthy: replicaHealthy, lagMs: 12 },
    ]),
  })
  primaryAddr = primary.redAddr
  replicaAddr = replica.redAddr

  try {
    // (a) Healthy replica: read routes to replica, Hello.read_only=true sent on wire, write rejected with READ_ONLY.
    const db = await connect(`${primaryAddr}?mode=read-only&maxLagMs=50`)
    try {
      assert.equal(db.connectionMode, 'read-only')
      assert.equal(db.effectiveRoutingMode, 'direct')
      assert.ok(primary.hellos.length > 0 && primary.hellos.every((h) => h.read_only === true && (h.features & Features.READ_ONLY) !== 0))
      assert.ok(replica.hellos.length > 0 && replica.hellos.every((h) => h.read_only === true && (h.features & Features.READ_ONLY) !== 0))

      const res = await db.query('SELECT 1')
      assert.deepEqual(res.rows, [{ peer: 'replica' }])
      assert.equal(primary.queries.length, 0, 'read-only SELECT must not touch primary')

      await assert.rejects(
        db.query('INSERT INTO t VALUES (1)'),
        (err) => err instanceof RedDBError && err.code === 'READ_ONLY',
      )
      await assert.rejects(
        db.query('BEGIN READ WRITE'),
        (err) => err instanceof RedDBError && err.code === 'READ_ONLY',
      )
      assert.equal(primary.queries.length, 0, 'rejected write must not touch primary')
    } finally {
      await db.close()
    }

    // (b) No eligible replica (unhealthy) + default allowPrimaryFallback=false -> fails closed with READ_ONLY!
    replicaHealthy = false
    const dbStrict = await connect(`${primaryAddr}?mode=read-only`)
    try {
      await assert.rejects(
        dbStrict.query('SELECT 1'),
        (err) => err instanceof RedDBError && err.code === 'READ_ONLY',
      )
      assert.equal(primary.queries.length, 0, 'strict read-only must NEVER silently fall back to primary')
    } finally {
      await dbStrict.close()
    }

    // (c) Explicit allowPrimaryFallback=true -> allows read on primary (still with Hello.read_only=true!).
    const dbFallback = await connect(`${primaryAddr}?mode=read-only&allowPrimaryFallback=true`)
    try {
      const res = await dbFallback.query('SELECT 1')
      assert.deepEqual(res.rows, [{ peer: 'primary' }])
      assert.equal(primary.queries.length, 1)
    } finally {
      await dbFallback.close()
    }
  } finally {
    await Promise.all([primary.close(), replica.close()])
  }
})

// ---------------------------------------------------------------------------
// 4. HTTP mode=read-only sends X-RedDB-Read-Only: true + single-endpoint zero peer dials
// ---------------------------------------------------------------------------

test('b118d: HTTP mode=read-only + routing=single-endpoint sends X-RedDB-Read-Only and makes zero peer dials', async () => {
  const peer = await startMockHttpServer(() => ({
    ok: true, statement: 'SELECT', affected: 0, columns: ['peer'], rows: [{ peer: 'peer-should-not-be-dialed' }],
  }))
  const seed = await startMockHttpServer((req) => {
    if (req.url.startsWith('/v1/topology')) {
      return {
        version: 1,
        epoch: '1',
        primary: { addr: peer.baseUrl, region: '' },
        replicas: [{ addr: peer.baseUrl, region: '', healthy: true, lag_ms: 1, last_applied_lsn: '1', rebootstrapping: false }],
      }
    }
    return {
      ok: true,
      statement: 'SELECT',
      affected: 0,
      columns: ['ro'],
      rows: [{ ro: req.headers['x-reddb-read-only'] ?? null }],
    }
  })
  try {
    const db = await connect(`${seed.baseUrl}?mode=read-only&routing=single-endpoint`)
    try {
      assert.equal(db.connectionMode, 'read-only')
      assert.equal(db.effectiveRoutingMode, 'single-endpoint')
      const res = await db.query('SELECT 1')
      assert.deepEqual(res.rows, [{ ro: 'true' }])
      assert.equal(peer.requests.length, 0, 'single-endpoint must make ZERO peer dials')
      assert.equal(
        seed.requests.filter((r) => r.url.includes('topology')).length,
        0,
        'single-endpoint must not fetch topology',
      )
      assert.ok(
        seed.requests.every((r) => r.headers['x-reddb-read-only'] === 'true'),
        'every HTTP request must carry X-RedDB-Read-Only: true',
      )
    } finally {
      await db.close()
    }
  } finally {
    await Promise.all([seed.close(), peer.close()])
  }
})

// ---------------------------------------------------------------------------
// 5. Sharded direct routing: /cluster/topology + hot_mirror_replicas + 0x31
//    MovedRedirect + NEVER auto-retrying ambiguous writes on transport drop
// ---------------------------------------------------------------------------

test('b118d: sharded direct routing routes by BLAKE3 slot, honors hot_mirror_replicas, handles 0x31 MOVED, and never retries dropped writes', async () => {
  // tenant-1 -> slot 14328 (range 2: [8192, 16384)), orders:1001 -> slot 5554 (range 1: [0, 8192))
  let movedOnce = false
  let owner2Ref = null
  const owner1 = await startMockRedWirePeer('owner1', {
    onQuery: ({ sql, corr }) => {
      if (sql.includes('DROP_WRITE')) return 'DROP'
      if (sql.includes('TRIGGER_TX_MOVED')) {
        return encodeRedWireFrame(
          MessageKind.MovedRedirect,
          corr,
          JSON.stringify({
            collection: 'orders',
            range_id: 1,
            slot: 5554,
            owner_addr: owner2Ref.hostPort,
            ownership_epoch: 3,
            catalog_version: 3,
            reason: 'transaction',
          }),
        )
      }
      if (sql.includes('TRIGGER_MOVED') && !movedOnce) {
        movedOnce = true
        return encodeRedWireFrame(
          MessageKind.MovedRedirect,
          corr,
          JSON.stringify({
            collection: 'orders',
            range_id: 1,
            slot: 5554,
            owner_addr: owner2Ref.hostPort,
            ownership_epoch: 2,
            catalog_version: 2,
            reason: 'range moved to owner2',
          }),
        )
      }
      return null
    },
  })
  const owner2 = await startMockRedWirePeer('owner2')
  owner2Ref = owner2
  const mirror2 = await startMockRedWirePeer('mirror2')

  const clusterSeed = await startMockHttpServer((req) => {
    if (req.url === '/cluster/topology') {
      return {
        peers: [
          { node_id: 'n1', redwire_addr: owner1.hostPort },
          { node_id: 'n2', redwire_addr: owner2.hostPort },
          { node_id: 'm2', redwire_addr: mirror2.hostPort },
        ],
        ranges: [
          {
            collection: 'orders',
            range_id: 1,
            slot_start: 0,
            slot_end: 8192,
            owner_id: 'n1',
            owner_redwire_addr: owner1.hostPort,
            hot_mirror_replicas: [],
            ownership_epoch: 1,
            catalog_version: 1,
          },
          {
            collection: 'orders',
            range_id: 2,
            slot_start: 8192,
            slot_end: 16384,
            owner_id: 'n2',
            owner_redwire_addr: owner2.hostPort,
            hot_mirror_replicas: ['m2'],
            ownership_epoch: 1,
            catalog_version: 1,
          },
        ],
      }
    }
    return { status: 404, body: { ok: false, error: 'not found' } }
  })

  try {
    // (a) Read-write direct routing: range 1 -> owner1, range 2 -> owner2, 0x31 MOVED redirects to owner2, dropped write NOT retried.
    const rw = await connect(owner1.redAddr, {
      routing: 'direct',
      clusterHttpSeed: clusterSeed.baseUrl,
    })
    try {
      const r2 = await rw.queryForKey('orders', 'tenant-1', 'SELECT * FROM orders WHERE id = 1')
      assert.deepEqual(r2.rows, [{ peer: 'owner2' }])

      const moved = await rw.queryForKey('orders', 'orders:1001', 'SELECT * FROM orders WHERE tag = \'TRIGGER_MOVED\'')
      assert.deepEqual(moved.rows, [{ peer: 'owner2' }])
      assert.equal(movedOnce, true)

      // Subsequent query for range 1 now hits owner2 directly from updated RoutingCache!
      const owner1Before = owner1.queries.length
      const cached = await rw.queryForKey('orders', 'orders:1001', 'SELECT * FROM orders')
      assert.deepEqual(cached.rows, [{ peer: 'owner2' }])
      assert.equal(owner1.queries.length, owner1Before, 'RoutingCache must remember MOVED owner')
    } finally {
      await rw.close()
    }

    // (b) Dropped write must NEVER be auto-retried!
    const rwDrop = await connect(owner1.redAddr, {
      routing: 'direct',
      clusterHttpSeed: clusterSeed.baseUrl,
    })
    try {
      const owner1Before = owner1.queries.length
      await assert.rejects(
        rwDrop.queryForKey('orders', 'orders:1001', "INSERT INTO orders VALUES ('DROP_WRITE')"),
      )
      assert.equal(owner1.queries.length, owner1Before + 1, 'ambiguous dropped write must NEVER be retried')

      // MOVED with reason="transaction" must be terminal (NEVER auto-retried on another node!).
      const owner2BeforeTx = owner2.queries.length
      await assert.rejects(
        rwDrop.queryForKey('orders', 'orders:1001', "SELECT 'TRIGGER_TX_MOVED'"),
        (err) => err instanceof RedDBError && err.code === 'MOVED',
      )
      assert.equal(owner2.queries.length, owner2BeforeTx, 'MOVED reason=transaction must NEVER auto-retry on another node')
    } finally {
      await rwDrop.close()
    }

    // (c) Read-only direct routing: range 2 routes to hot_mirror_replicas (`mirror2`), range 1 (no mirrors) fails closed with READ_ONLY!
    const ro = await connect(owner1.redAddr, {
      mode: 'read-only',
      routing: 'direct',
      clusterHttpSeed: clusterSeed.baseUrl,
    })
    try {
      const owner2Before = owner2.queries.length
      const rMirror = await ro.queryForKey('orders', 'tenant-1', 'SELECT * FROM orders')
      assert.deepEqual(rMirror.rows, [{ peer: 'mirror2' }])
      assert.equal(owner2.queries.length, owner2Before, 'read-only must route to hot_mirror_replicas, not owner')

      await assert.rejects(
        ro.queryForKey('orders', 'orders:1001', 'SELECT * FROM orders'),
        (err) => err instanceof RedDBError && err.code === 'READ_ONLY',
      )
    } finally {
      await ro.close()
    }
  } finally {
    await Promise.all([owner1.close(), owner2.close(), mirror2.close(), clusterSeed.close()])
  }
})

// ---------------------------------------------------------------------------
// 6. Auto mode degrades cleanly to single-endpoint when advertised peers are
//    unreachable or TLS-downgraded (zero dial storms!)
// ---------------------------------------------------------------------------

test('b118d: routing=auto degrades cleanly to single-endpoint when topology advertises unreachable peer', async () => {
  // Reserve and immediately close a port so it is guaranteed unreachable (ECONNREFUSED).
  const deadServer = createTcpServer()
  deadServer.listen(0, '127.0.0.1')
  await once(deadServer, 'listening')
  const deadPort = deadServer.address().port
  await new Promise((r) => deadServer.close(r))

  const seed = await startMockRedWirePeer('seed-lb', {
    topology: () => encodeTopologyV1(`red://127.0.0.1:${deadPort}`, []),
  })
  try {
    const db = await connect(`${seed.redAddr}?routing=auto`)
    try {
      assert.equal(db.effectiveRoutingMode, 'single-endpoint')
      const r1 = await db.query('SELECT 1')
      const r2 = await db.query('SELECT 2')
      assert.deepEqual(r1.rows, [{ peer: 'seed-lb' }])
      assert.deepEqual(r2.rows, [{ peer: 'seed-lb' }])
    } finally {
      await db.close()
    }
  } finally {
    await seed.close()
  }
})
