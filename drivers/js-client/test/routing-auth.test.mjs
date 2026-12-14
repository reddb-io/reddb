import { test } from 'node:test'
import assert from 'node:assert/strict'
import { RoutingClient, connectRouted } from '../src/core/routing.js'
import { CREDENTIALS, bindCredentials, credentialsOf, withSessionToken } from '../src/core/credentials.js'

const HOUR = 3_600_000

class FakeDB {
  constructor(client) { this.client = client }
  async close() { await this.client.close() }
}

/**
 * A fake cluster driven through the real `connectRouted`. `connectDirect`
 * mirrors the shipped entry points: take a session token from the pool,
 * open a transport with it, bind the credentials, retry auth once.
 */
function cluster({ protocol = 'http', primary = `${protocol}://db:5050`, replicas = [], loginUrl, rejectToken = () => false } = {}) {
  const clock = { now: 1_000_000 }
  const stats = { logins: 0, dials: 0, topology: 0, loginUrls: [] }
  const login = async (url) => {
    stats.logins++
    stats.loginUrls.push(url)
    return { token: `token-${stats.logins}`, expires_at: clock.now + HOUR }
  }
  const transport = (address, token) => ({
    token,
    closed: false,
    binaryQueryParams: protocol === 'red',
    setToken: protocol === 'red' ? undefined : function setToken(value) { this.token = value },
    async call(method) {
      if (rejectToken(this.token, method)) throw Object.assign(new Error('unauthorized'), { code: 'HTTP_401' })
      if (method === 'topology') {
        stats.topology++
        return { version: 1, primary: { addr: primary }, replicas: replicas.map((addr) => ({ addr, healthy: true })) }
      }
      return { address, token: this.token }
    },
    async close() { this.closed = true },
  })
  const connectDirect = async (uri, options, discovery = false) => {
    if (discovery) stats.dials++
    const url = new URL(uri)
    const credentials = options[CREDENTIALS].session(() => `http://${url.host}/auth/login`)
    return withSessionToken(credentials, async (token) => {
      if (rejectToken(token, 'handshake')) throw Object.assign(new Error('refused'), { code: 'AUTH_REFUSED' })
      const client = transport(`${protocol}://${url.host}`, token)
      bindCredentials(client, credentials)
      return new FakeDB(client)
    })
  }
  const connect = (auth) => connectRouted(primary, { auth: { username: 'svc', password: 'pw', loginUrl, ...auth } }, connectDirect, {
    now: () => clock.now,
    random: () => 0.5,
    login,
  })
  return { clock, stats, connect }
}

test('(a) a long-lived connection logs in once per token lifetime, not once per refresh', async () => {
  const { clock, stats, connect } = cluster()
  const db = await connect()
  assert.equal(stats.logins, 1)
  for (let cycle = 0; cycle < 100; cycle++) {
    clock.now += 30_001
    await db.client.call('query', { sql: 'SELECT 1' })
  }
  assert.equal(stats.topology, 101, 'membership is still refreshed every 30 s')
  assert.equal(stats.logins, 1, '50 minutes of refreshes reuse the first token')
  assert.equal(stats.dials, 0, 'discovery reuses the seed connection')

  // Three hours of refreshes: about one login per hour, never per refresh.
  for (let cycle = 0; cycle < 360; cycle++) {
    clock.now += 30_001
    const result = await db.client.call('query', { sql: 'SELECT 1' })
    assert.equal(result.token, `token-${stats.logins}`, 'HTTP/gRPC clients follow the refreshed token')
  }
  assert.ok(stats.logins >= 3 && stats.logins <= 5, String(stats.logins))
  await db.close()
})

test('(a) red:// endpoints and replicas are dialed with the session token, not the password', async () => {
  const loginUrl = 'http://login:5055/auth/login'
  const { clock, stats, connect } = cluster({
    protocol: 'red', primary: 'red://primary:5050', replicas: ['red://replica-1:5050', 'red://replica-2:5050'], loginUrl,
  })
  const db = await connect()
  assert.equal(stats.dials, 2, 'one long-lived connection per replica')
  for (let cycle = 0; cycle < 20; cycle++) {
    clock.now += 30_001
    await db.client.call('get', {})
  }
  assert.equal(stats.logins, 1)
  assert.deepEqual(stats.loginUrls, [loginUrl])
  assert.equal(stats.dials, 2, 'refreshes neither reconnect nor log in')
  await db.close()
})

test('(b) concurrent endpoint dials after expiry share one login', async () => {
  // red:// discovery does not need a token, so only the endpoint dials log in.
  const replicas = Array.from({ length: 6 }, (_, index) => `red://replica-${index}:5050`)
  const { clock, stats, connect } = cluster({ protocol: 'red', loginUrl: 'http://login:5055/auth/login' })
  const db = await connect()
  assert.equal(stats.logins, 1)
  clock.now += HOUR // the shared token is expired when the replicas appear
  const router = db.client
  router.refreshAt = 0
  // Grow the membership: every new replica is dialed concurrently.
  const topology = router.clients.get(router.seed).resolved
  const call = topology.call.bind(topology)
  topology.call = async (method, params) => {
    if (method === 'topology') return { version: 1, primary: { addr: router.seed }, replicas: replicas.map((addr) => ({ addr, healthy: true })) }
    return call(method, params)
  }
  await router.call('get', {})
  assert.equal(router.replicas.length, 6)
  assert.equal(stats.logins, 2, 'six dials, one login')
  await db.close()
})

test('(d) a 401 renews the token once and retries; a persistent 401 is surfaced', async () => {
  const revoked = new Set()
  const { stats, connect } = cluster({ rejectToken: (token, method) => method !== 'topology' && revoked.has(token) })
  const db = await connect()
  revoked.add('token-1')
  const result = await db.client.call('query', { sql: 'SELECT 1' })
  assert.equal(result.token, 'token-2')
  assert.equal(stats.logins, 2)

  revoked.add('token-2')
  revoked.add('token-3')
  await assert.rejects(db.client.call('query', { sql: 'SELECT 1' }), { code: 'HTTP_401' })
  assert.equal(stats.logins, 3, 'exactly one re-login for the failure')
  await db.close()
})

test('(e) while logins are rate limited, calls fail fast and no login is attempted', async () => {
  const { clock, stats, connect } = cluster()
  const db = await connect()
  const credentials = credentialsOf(db.client.clients.get(db.client.seed).resolved)
  const limited = Object.assign(new Error('slow down'), { code: 'AUTH_LOGIN_RATE_LIMITED', status: 429, retryAfterMs: 10_000 })
  const original = credentials.loginFn
  let attempts = 0
  credentials.loginFn = async (...args) => {
    attempts++
    if (attempts === 1) throw limited
    return original(...args)
  }
  clock.now += HOUR + 1 // token expired: the next call must log in
  await assert.rejects(db.client.call('query', { sql: 'SELECT 1' }), (error) => error === limited)
  for (let index = 0; index < 20; index++) {
    clock.now += 500
    await assert.rejects(db.client.call('query', { sql: 'SELECT 1' }), (error) => error === limited)
  }
  assert.equal(attempts, 1, 'no login inside Retry-After + jitter (11 s with random 0.5)')
  clock.now += 1_000
  assert.equal((await db.client.call('query', { sql: 'SELECT 1' })).token, 'token-2')
  assert.equal(attempts, 2)
  assert.equal(stats.logins, 2)
  await db.close()
})

test('(f) failed refreshes back off exponentially with full jitter and reset on success', async () => {
  let now = 0
  let topologyCalls = 0
  let failing = false
  let resetNext = false
  const seed = 'http://db:5050'
  const transport = {
    async call(method) {
      if (method !== 'topology') {
        if (resetNext) { resetNext = false; throw Object.assign(new Error('reset'), { code: 'ECONNRESET' }) }
        return 'ok'
      }
      topologyCalls++
      if (failing) throw Object.assign(new Error('slow'), { code: 'ETIMEDOUT' })
      return { version: 1, primary: { addr: seed }, replicas: [] }
    },
    async close() {},
  }
  const client = await new RoutingClient(seed, transport, async () => transport, 'http', {
    now: () => now, random: () => 0.999999,
  }).initialize()
  assert.equal(topologyCalls, 1)
  failing = true
  now += 30_000
  await client.call('get', {})
  assert.equal(topologyCalls, 2)
  const windows = []
  for (let attempt = 0; attempt < 7; attempt++) {
    const until = client.refreshAt
    windows.push(until - now)
    // Operations inside the window do not refresh, even after an I/O error.
    now = until - 1
    await client.call('get', {})
    resetNext = true
    await assert.rejects(client.call('insert', {}), { code: 'ECONNRESET' })
    await client.call('get', {})
    assert.equal(topologyCalls, 2 + attempt, 'an I/O error does not bypass the backoff window')
    now = until
    await client.call('get', {})
  }
  assert.deepEqual(windows, [999, 1999, 3999, 7999, 15999, 29999, 29999])
  assert.equal(topologyCalls, 9)
  failing = false
  now = client.refreshAt
  await client.call('get', {})
  assert.equal(client.refreshFailures, 0)
  assert.equal(client.refreshAt - now, 30_000, 'success restores the normal 30 s cadence')
  await client.close()
})

test('(g) discovery reuses the live seed client; a dead seed is redialed once', async () => {
  let now = 0
  let dials = 0
  const seed = 'red://db:5050'
  const make = () => ({
    closed: false,
    binaryQueryParams: true,
    async call(method) {
      if (this.closed) throw Object.assign(new Error('closed'), { code: 'CLOSED' })
      if (method === 'topology') return { version: 1, primary: { addr: seed }, replicas: [] }
      return 'ok'
    },
    async close() { this.closed = true },
  })
  const initial = make()
  const client = await new RoutingClient(seed, initial, async () => { dials++; return make() }, 'red', { now: () => now }).initialize()
  for (let cycle = 0; cycle < 10; cycle++) {
    now += 30_001
    assert.equal(await client.call('query', { sql: 'SELECT 1' }), 'ok')
  }
  assert.equal(dials, 0)
  initial.closed = true
  now += 30_001
  assert.equal(await client.call('query', { sql: 'SELECT 1' }), 'ok')
  assert.equal(dials, 1, 'the replacement discovery connection is kept as the endpoint')
  now += 30_001
  await client.call('query', { sql: 'SELECT 1' })
  assert.equal(dials, 1)
  await client.close()
})

test('(g) a busy binary seed is not blocked: discovery dials a side connection', async () => {
  const seed = 'red://db:5050'
  let dials = 0
  let releaseWait
  const transport = {
    binaryQueryParams: true,
    async call(method) {
      if (method === 'topology') return { version: 1, primary: { addr: seed }, replicas: [] }
      if (method === 'queue_wait') await new Promise((resolve) => { releaseWait = resolve })
      return method
    },
    async close() {},
  }
  const side = { ...transport, async close() {} }
  const client = await new RoutingClient(seed, transport, async () => { dials++; return side }, 'red').initialize()
  const waiting = client.call('queue_wait', {})
  await new Promise((resolve) => setImmediate(resolve))
  await client.refresh()
  assert.equal(dials, 1, 'the in-flight wait owns the seed socket')
  releaseWait()
  assert.equal(await waiting, 'queue_wait')
  await client.close()
})

test('(g) tokens rejected right after login do not turn every operation into a login', async () => {
  let rejecting = false
  const { stats, connect } = cluster({ rejectToken: (token, method) => rejecting && method === 'query' })
  const db = await connect()
  assert.equal(stats.logins, 1)
  rejecting = true
  for (let op = 0; op < 50; op++) {
    await assert.rejects(db.client.call('query', { sql: 'SELECT 1' }), { code: 'HTTP_401' })
  }
  // token-1 was accepted before: one renewal. token-2 was rejected fresh:
  // one immediate retry. token-3 rejected fresh again: back off.
  assert.equal(stats.logins, 3, `50 operations must not cost ${stats.logins} logins`)
  await db.close()
})
