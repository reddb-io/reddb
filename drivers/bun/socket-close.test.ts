import { test } from 'bun:test'
import { strict as assert } from 'node:assert'
import { execFileSync } from 'node:child_process'
import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { createServer, type Socket } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { connect, connectTls } from './index'
import { frame } from './test/frame-fixture'

async function peer(immediateClose = false) {
  const sockets = new Set<Socket>()
  const server = createServer(socket => {
    sockets.add(socket)
    socket.on('close', () => sockets.delete(socket))
    socket.on('error', () => {}) // The client deliberately closes malformed peers.
    if (immediateClose) { socket.end(); return }
    let input = Buffer.alloc(0)
    let preamble = false
    socket.on('data', chunk => {
      input = Buffer.concat([input, chunk])
      if (!preamble) {
        if (input.length < 2) return
        assert.deepEqual([...input.subarray(0, 2)], [0xfe, 1])
        input = input.subarray(2)
        preamble = true
      }
      while (input.length >= 16) {
        const length = input.readUInt32LE(0)
        assert(length >= 16 && length <= 16 * 1024 * 1024)
        if (input.length < length) return
        const request = input.subarray(0, length)
        input = input.subarray(length)
        if (request[4] === 0x16) { socket.end(); return }
        const sql = request.subarray(16).toString()
        let response: Buffer
        if (request[4] === 0x10) response = frame('{"auth":"anonymous","features":0}', 0x11)
        else if (request[4] === 0x13) response = frame('{"features":0}', 0x14)
        else if (sql === 'peer-close') { socket.end(); return }
        else if (sql === 'malformed') { socket.end(Buffer.alloc(16)); return }
        else if (sql === 'partial') { socket.end(frame('unfinished body').subarray(0, 19)); return }
        else response = frame(JSON.stringify({ data: 'r'.repeat(512 * 1024) }))
        request.copy(response, 8, 8, 16)
        for (let offset = 0; offset < response.length; offset += 1024) socket.write(response.subarray(offset, offset + 1024))
      }
    })
  })
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve))
  const address = server.address()
  assert(address && typeof address === 'object')
  return {
    endpoint: `127.0.0.1:${address.port}`,
    async close() {
      for (const socket of sockets) socket.destroy()
      await new Promise<void>(resolve => server.close(() => resolve()))
    },
  }
}

test('actual Bun TCP preserves a large query result', async () => {
  const server = await peer()
  let db: Awaited<ReturnType<typeof connect>> | undefined
  try {
    db = await connect(server.endpoint)
    assert.deepEqual(await db.queryParsed('large'), { data: 'r'.repeat(512 * 1024) })
  } finally { db?.close(); await server.close() }
})

for (const sql of ['peer-close', 'partial', 'malformed']) {
  test(`actual Bun TCP rejects ${sql} without replay`, async () => {
    const server = await peer()
    let db: Awaited<ReturnType<typeof connect>> | undefined
    try {
      db = await connect(server.endpoint)
      const code = sql === 'malformed' ? 'FRAME_INVALID_LENGTH' : 'CONNECTION_CLOSED'
      await assert.rejects(db.query(sql), { code })
      if (sql === 'malformed') await assert.rejects(db.query('later'), { code })
      else assert.equal(JSON.parse(await db.query('later')).data.length, 512 * 1024)
    } finally { db?.close(); await server.close() }
  })
}

test('actual Bun TCP rejects a peer that closes before authentication', async () => {
  const server = await peer(true)
  try { await assert.rejects(connect(server.endpoint)) }
  finally { await server.close() }
})

test('an address for TLS starts with a TLS handshake', async () => {
  let first: number | undefined
  const server = createServer(socket => {
    socket.on('error', () => {})
    socket.once('data', data => { first = data[0]; socket.destroy() })
  })
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve))
  const address = server.address()
  assert(address && typeof address === 'object')
  const host = `127.0.0.1:${address.port}`
  try {
    for (const uri of [`reds://${host}`, `red://${host}?tls=true`, `red://${host}?proto=redwires`, `red://${host}?sslmode=verify-full`]) {
      first = undefined
      await assert.rejects(connect(uri))
      assert.equal(first, 0x16, uri)
    }
    first = undefined
    for (const query of ['proto=redss', 'sslmode=verify_full', 'ca=/x.pem', 'cert=/x.pem', 'key=/x.pem']) {
      await assert.rejects(connect(`red://${host}?${query}`), { code: 'INVALID_URI' })
    }
    await assert.rejects(connect(`red://${host}`, { ca: 'x' }), { code: 'INVALID_URI' })
    assert.equal(first, undefined)
    await assert.rejects(connect(`red://${host}`))
    assert.equal(first, 0xfe)
  } finally {
    await new Promise<void>(resolve => server.close(() => resolve()))
  }
})

test('a token is sent only after the certificate was accepted', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'reddb-bun-tls-'))
  const certificate = (host: string) => {
    const key = join(dir, `${host}.key`)
    const cert = join(dir, `${host}.pem`)
    execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
      '-keyout', key, '-out', cert, '-subj', `/CN=${host}`, '-addext', `subjectAltName=DNS:${host}`],
    { stdio: 'ignore', env: { ...process.env, MSYS2_ARG_CONV_EXCL: '*' } })
    return { key: readFileSync(key, 'utf8'), cert: readFileSync(cert, 'utf8') }
  }
  const servers: { stop(force?: boolean): void }[] = []
  const received = new Map<number, string>()
  const listen = (identity: { key: string; cert: string }) => {
    const server = Bun.listen<{ input: Buffer; preamble: boolean }>({
      hostname: 'localhost',
      port: 0,
      tls: identity,
      socket: {
        open(socket) { socket.data = { input: Buffer.alloc(0), preamble: false } },
        data(socket, chunk) {
          const port = socket.localPort
          received.set(port, (received.get(port) ?? '') + chunk.toString('latin1'))
          const state = socket.data
          state.input = Buffer.concat([state.input, chunk])
          if (!state.preamble) {
            if (state.input.length < 2) return
            state.input = state.input.subarray(2)
            state.preamble = true
          }
          while (state.input.length >= 16) {
            const length = state.input.readUInt32LE(0)
            if (state.input.length < length) return
            const request = state.input.subarray(0, length)
            state.input = state.input.subarray(length)
            let response: Buffer
            if (request[4] === 0x10) response = frame('{"auth":"bearer","features":0}', 0x11)
            else if (request[4] === 0x13) response = frame('{"features":0}', 0x14)
            else response = frame(JSON.stringify({ size: length - 16 }))
            request.copy(response, 8, 8, 16)
            socket.write(response)
          }
        },
      },
    })
    servers.push(server)
    return { host: `localhost:${server.port}`, seen: () => received.get(server.port) ?? '' }
  }
  try {
    const own = certificate('localhost')
    const other = certificate('other.example')
    const right = listen(own)
    const unknown = listen(own)
    const wrong = listen(other)
    const opts = { ca: own.cert, token: 'test-token' }

    for (const open of [() => connect(`reds://${right.host}`, opts), () => connectTls(right.host, opts)]) {
      const db = await open()
      const size = 4 * 1024 * 1024
      assert.deepEqual(JSON.parse(await db.query('x'.repeat(size))), { size })
      db.close()
    }
    assert(right.seen().includes('test-token'))

    await assert.rejects(connect(`reds://${unknown.host}`, { token: 'test-token' }), { code: 'TLS_REFUSED' })
    await assert.rejects(connect(`reds://${wrong.host}`, { ...opts, ca: other.cert }), { code: 'TLS_REFUSED' })
    await assert.rejects(connect(`red://${unknown.host}?tls=yes`, opts), { code: 'INVALID_URI' })
    assert.equal(unknown.seen() + wrong.seen(), '')
  } finally {
    for (const server of servers) server.stop(true)
    rmSync(dir, { recursive: true, force: true })
  }
})
