import { test } from 'bun:test'
import { strict as assert } from 'node:assert'
import { createServer as createHttpServer } from 'node:http'
import { createServer, type Socket } from 'node:net'
import {
  connect,
  HASH_SLOT_COUNT,
  HASH_SLOT_GOLDEN_VECTORS,
  hashShardKeyToSlot,
} from './index'
import { frame } from './test/frame-fixture'

const string = (value: string) => { const text=Buffer.from(value); const size=Buffer.alloc(4);size.writeUInt32LE(text.length);return Buffer.concat([size,text]) }
function topology(primary: string, replica: string) {
  const epoch=Buffer.alloc(8),count=Buffer.alloc(4),lag=Buffer.alloc(4)
  count.writeUInt32LE(1);lag.writeUInt32LE(10)
  const body=Buffer.concat([epoch,string(primary),string(''),count,string(replica),string(''),Buffer.from([1]),lag,epoch,Buffer.from([0])])
  const header=Buffer.alloc(5);header[0]=1;header.writeUInt32LE(body.length,1)
  return Buffer.concat([header,body])
}

test('native Bun TCP discovers, retains bearer auth, pins and never replays effects',async()=>{
  const sockets=new Set<Socket>(), calls: [string,string][]=[]
  let primary='',replica=''
  const peer=async(label:string)=>{
    const server=createServer(socket=>{
      sockets.add(socket);socket.on('close',()=>sockets.delete(socket));socket.on('error',()=>{})
      let input=Buffer.alloc(0),preamble=false
      socket.on('data',chunk=>{
        input=Buffer.concat([input,chunk])
        if(!preamble){if(input.length<2)return;input=input.subarray(2);preamble=true}
        while(input.length>=16){
          const length=input.readUInt32LE(0);if(input.length<length)return
          const request=input.subarray(0,length);input=input.subarray(length)
          const kind=request[4],payload=request.subarray(16)
          let response:Buffer
          if(kind===0x16){socket.end();return}
          if(kind===0x10) response=frame('{"auth":"bearer","features":3}',0x11)
          else if(kind===0x13){assert.equal(JSON.parse(payload.toString()).token,'secret');response=frame('{"features":3}',0x14)}
          else if(kind===0x32){assert.equal(payload.toString(),'red');response=frame(topology(primary,replica))}
          else {
            assert.equal(kind,0x28)
            const sql=payload.subarray(4,4+payload.readUInt32LE(0)).toString();calls.push([label,sql])
            if(sql.includes('effectful') || sql==='UPDATE lost'){socket.end();return}
            response=frame(JSON.stringify({label}))
          }
          request.copy(response,8,8,16);socket.write(response)
        }
      })
    })
    await new Promise<void>(resolve=>server.listen(0,'127.0.0.1',resolve))
    const address=server.address();assert(address && typeof address==='object')
    return {server,address:`red://127.0.0.1:${address.port}`}
  }
  const writer=await peer('primary'),reader=await peer('replica')
  primary=writer.address;replica=reader.address
  let client:Awaited<ReturnType<typeof connect>>|undefined
  try{
    client=await connect(primary.slice(6),{token:'secret'})
    assert.equal(client.supportsParams(),true)
    assert.equal(JSON.parse(await client.query('SELECT 1')).label,'primary')
    assert.equal(JSON.parse(await client.queryWithOptions('SELECT 1',{consistency:'local'})).label,'replica')
    await client.query('BEGIN')
    assert.equal(JSON.parse(await client.queryWithOptions('SELECT 1',{consistency:'local'})).label,'primary')
    await client.query('ROLLBACK')
    for(const sql of ['UPDATE lost','SELECT "effectful"()']){
      const before=calls.length;await assert.rejects(client.queryWithOptions(sql,{consistency:'local'}))
      assert.deepEqual(calls.slice(before),[['primary',sql]])
    }
  }finally{
    client?.close();for(const socket of sockets)socket.destroy()
    await Promise.all([writer.server,reader.server].map(server=>new Promise<void>(resolve=>server.close(()=>resolve()))))
  }
})

test('b118d: Bun driver BLAKE3 golden vectors, Hello.read_only, strict no-primary-fallback, single-endpoint, and sharded 0x31 MOVED + hot_mirror_replicas', async () => {
  assert.equal(HASH_SLOT_COUNT, 16384)
  for (const [keyBytes, expectedSlot] of HASH_SLOT_GOLDEN_VECTORS) {
    assert.equal(hashShardKeyToSlot(keyBytes), expectedSlot)
  }

  const sockets = new Set<Socket>()
  let movedOnce = false
  let owner2HostPort = ''

  const makePeer = async (
    label: string,
    opts: {
      onTopology?: () => Buffer | null
      onQuery?: (sql: string) => Buffer | 'DROP' | null
    } = {},
  ) => {
    const hellos: any[] = []
    const queries: string[] = []
    const server = createServer((socket) => {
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
          const request = input.subarray(0, length)
          input = input.subarray(length)
          const kind = request[4]
          const payload = request.subarray(16)
          let response: Buffer
          if (kind === 0x16) { socket.end(); return }
          if (kind === 0x10) {
            hellos.push(JSON.parse(payload.toString('utf8')))
            response = frame('{"auth":"anonymous","features":35}', 0x11)
          } else if (kind === 0x13) {
            response = frame('{"features":35}', 0x14)
          } else if (kind === 0x32) {
            const topo = opts.onTopology?.()
            response = topo ? frame(topo) : frame('no topology', 0x03)
          } else {
            const sql = kind === 0x28
              ? payload.subarray(4, 4 + payload.readUInt32LE(0)).toString('utf8')
              : payload.toString('utf8')
            queries.push(sql)
            const custom = opts.onQuery?.(sql)
            if (custom === 'DROP') { socket.destroy(); return }
            response = custom ?? frame(JSON.stringify({ label }))
          }
          request.copy(response, 8, 8, 16)
          socket.write(response)
        }
      })
    })
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
    const addr = server.address()
    assert(addr && typeof addr === 'object')
    return {
      server,
      hostPort: `127.0.0.1:${addr.port}`,
      redAddr: `red://127.0.0.1:${addr.port}`,
      hellos,
      queries,
    }
  }

  let primaryAddr = ''
  let replicaAddr = ''
  let replicaHealthy = true

  const primary = await makePeer('primary', {
    onTopology: () => {
      if (!replicaHealthy) {
        const epoch = Buffer.alloc(8), count = Buffer.alloc(4)
        const body = Buffer.concat([epoch, string(primaryAddr), string(''), count])
        const header = Buffer.alloc(5); header[0] = 1; header.writeUInt32LE(body.length, 1)
        return Buffer.concat([header, body])
      }
      return topology(primaryAddr, replicaAddr)
    },
    onQuery: (sql) => {
      if (sql.includes('TRIGGER_MOVED') && !movedOnce) {
        movedOnce = true
        return frame(JSON.stringify({
          collection: 'orders',
          range_id: 1,
          slot: 5554,
          owner_addr: owner2HostPort,
          ownership_epoch: 2,
          catalog_version: 2,
          reason: 'moved to owner2',
        }), 0x31)
      }
      if (sql.includes('TRIGGER_TX_MOVED')) {
        return frame(JSON.stringify({
          collection: 'orders',
          range_id: 1,
          slot: 5554,
          owner_addr: owner2HostPort,
          ownership_epoch: 3,
          catalog_version: 3,
          reason: 'transaction',
        }), 0x31)
      }
      if (sql.includes('DROP_WRITE')) return 'DROP'
      return null
    },
  })
  const replica = await makePeer('replica', {
    onTopology: () => topology(primaryAddr, replicaAddr),
  })
  const mirror2 = await makePeer('mirror2')
  primaryAddr = primary.redAddr
  replicaAddr = replica.redAddr
  owner2HostPort = replica.hostPort

  const httpSeed = createHttpServer((req, res) => {
    res.setHeader('content-type', 'application/json')
    if (req.url === '/cluster/topology') {
      res.end(JSON.stringify({
        peers: [
          { node_id: 'n1', redwire_addr: primary.hostPort },
          { node_id: 'n2', redwire_addr: replica.hostPort },
          { node_id: 'm2', redwire_addr: mirror2.hostPort },
        ],
        ranges: [
          {
            collection: 'orders',
            range_id: 1,
            slot_start: 0,
            slot_end: 8192,
            owner_id: 'n1',
            owner_redwire_addr: primary.hostPort,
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
            owner_redwire_addr: replica.hostPort,
            hot_mirror_replicas: ['m2'],
            ownership_epoch: 1,
            catalog_version: 1,
          },
        ],
      }))
      return
    }
    res.statusCode = 404
    res.end(JSON.stringify({ ok: false }))
  })
  await new Promise<void>((resolve) => httpSeed.listen(0, '127.0.0.1', resolve))
  const httpAddr = httpSeed.address()
  assert(httpAddr && typeof httpAddr === 'object')
  const clusterHttpSeed = `http://127.0.0.1:${httpAddr.port}`

  try {
    // 1. Strict ReadOnly sends Hello.read_only=true, routes to replica, rejects writes.
    const ro = await connect(primary.hostPort, { mode: 'read-only', maxLagMs: 50 })
    assert.equal(ro.connectionMode, 'read-only')
    assert.equal(ro.effectiveRoutingMode, 'direct')
    assert.ok(primary.hellos.every((h) => h.read_only === true && (h.features & 0x20) !== 0))
    assert.equal(JSON.parse(await ro.query('SELECT 1')).label, 'replica')
    assert.equal(primary.queries.length, 0)
    await assert.rejects(ro.query('INSERT INTO t VALUES (1)'), (err: any) => err.code === 'READ_ONLY')
    ro.close()

    // 2. Unhealthy replica + default allowPrimaryFallback=false fails closed without hitting primary.
    replicaHealthy = false
    const roStrict = await connect(`${primary.hostPort}?mode=read-only`)
    await assert.rejects(roStrict.query('SELECT 1'), (err: any) => err.code === 'READ_ONLY')
    assert.equal(primary.queries.length, 0)
    roStrict.close()

    // 3. Single-endpoint pins to seed with zero peer dials!
    replicaHealthy = true
    const replicaHellosBefore = replica.hellos.length
    const se = await connect(primary.hostPort, { mode: 'read-only', routing: 'single-endpoint' })
    assert.equal(se.effectiveRoutingMode, 'single-endpoint')
    assert.equal(JSON.parse(await se.query('SELECT 1')).label, 'primary')
    assert.equal(replica.hellos.length, replicaHellosBefore, 'single-endpoint must not dial peers')
    se.close()

    // 4. Sharded direct routing: 0x31 MOVED + hot_mirror_replicas + never retry dropped write.
    const shardedRw = await connect(primary.hostPort, { routing: 'direct', clusterHttpSeed })
    assert.equal(JSON.parse(await shardedRw.queryForKey('orders', 'orders:1001', "SELECT 'TRIGGER_MOVED'")).label, 'replica')
    assert.equal(movedOnce, true)
    shardedRw.close()

    const shardedDrop = await connect(primary.hostPort, { routing: 'direct', clusterHttpSeed })
    const pBefore = primary.queries.length
    await assert.rejects(shardedDrop.queryForKey('orders', 'orders:1001', "INSERT INTO orders VALUES ('DROP_WRITE')"))
    assert.equal(primary.queries.length, pBefore + 1, 'dropped write must never be retried')
    const rBeforeTx = replica.queries.length
    await assert.rejects(
      shardedDrop.queryForKey('orders', 'orders:1001', "SELECT 'TRIGGER_TX_MOVED'"),
      (err: any) => err.code === 'MOVED',
    )
    assert.equal(replica.queries.length, rBeforeTx, 'MOVED reason=transaction must never auto-retry')
    shardedDrop.close()

    const shardedRo = await connect(primary.hostPort, { mode: 'read-only', routing: 'direct', clusterHttpSeed })
    assert.equal(JSON.parse(await shardedRo.queryForKey('orders', 'tenant-1', 'SELECT 1')).label, 'mirror2')
    await assert.rejects(
      shardedRo.queryForKey('orders', 'orders:1001', 'SELECT 1'),
      (err: any) => err.code === 'READ_ONLY',
    )
    shardedRo.close()
  } finally {
    for (const socket of sockets) socket.destroy()
    await Promise.all([
      new Promise<void>((r) => primary.server.close(() => r())),
      new Promise<void>((r) => replica.server.close(() => r())),
      new Promise<void>((r) => mirror2.server.close(() => r())),
      new Promise<void>((r) => httpSeed.close(() => r())),
    ])
  }
})
