import { test } from 'node:test'
import assert from 'node:assert/strict'
import { login } from '../src/core/auth.js'
import {
  CredentialPool,
  SessionCredentials,
  StaticCredentials,
  parseRetryAfter,
  withSessionToken,
  LOGIN_RATE_LIMITED,
} from '../src/core/credentials.js'

const HOUR = 3_600_000

function fakeLogin({ now, ttlMs = HOUR, failWith = () => null } = {}) {
  const state = { calls: 0, issued: [] }
  state.login = async (url, { username }) => {
    state.calls++
    const failure = failWith(state.calls)
    if (failure) throw failure
    const token = `${username}-token-${state.calls}`
    state.issued.push(token)
    return { token, username, role: 'write', expires_at: now() + ttlMs }
  }
  return state
}

function rateLimited(retryAfterMs) {
  return Object.assign(new Error('slow down'), { code: LOGIN_RATE_LIMITED, status: 429, retryAfterMs })
}

function holder({ clock, login: loginFn, random = () => 0.5 }) {
  return new SessionCredentials({
    loginUrl: 'http://db:5055/auth/login', username: 'svc', password: 'pw',
    login: loginFn, now: () => clock.now, random,
  })
}

test('login() turns HTTP 429 into AUTH_LOGIN_RATE_LIMITED with retryAfterMs', async () => {
  const fetch429 = (retryAfter, body = { ok: false, error: 'too many logins' }) => async () => ({
    ok: false,
    status: 429,
    headers: new Headers(retryAfter == null ? {} : { 'retry-after': retryAfter }),
    json: async () => body,
  })
  const credentials = { username: 'svc', password: 'pw' }
  await assert.rejects(login('http://db/auth/login', credentials, { fetch: fetch429('7') }), (error) => {
    assert.equal(error.name, 'RedDBError')
    assert.equal(error.code, 'AUTH_LOGIN_RATE_LIMITED')
    assert.equal(error.status, 429)
    assert.equal(error.retryAfterMs, 7000)
    assert.equal(error.message, 'too many logins')
    return true
  })
  const now = Date.parse('2026-12-08T12:00:00Z')
  await assert.rejects(
    login('http://db/auth/login', credentials, { fetch: fetch429('Tue, 08 Dec 2026 12:00:30 GMT'), now: () => now }),
    { code: 'AUTH_LOGIN_RATE_LIMITED', retryAfterMs: 30_000 },
  )
  await assert.rejects(login('http://db/auth/login', credentials, { fetch: fetch429(null) }), { retryAfterMs: 5000 })
  await assert.rejects(login('http://db/auth/login', credentials, { fetch: fetch429('86400') }), { retryAfterMs: 300_000 })
  await assert.rejects(login('http://db/auth/login', credentials, { fetch: fetch429('garbage') }), { retryAfterMs: 5000 })
  // The server's own error code stays available on `data`.
  await assert.rejects(
    login('http://db/auth/login', credentials, { fetch: fetch429('2', { ok: false, error_code: 'RATE_LIMITED', error: 'x' }) }),
    (error) => error.code === 'AUTH_LOGIN_RATE_LIMITED' && error.data.error_code === 'RATE_LIMITED' && error.retryAfterMs === 2000,
  )
})

test('parseRetryAfter clamps and rejects invalid values', () => {
  const now = Date.parse('2026-12-08T12:00:00Z')
  assert.equal(parseRetryAfter('0', now), 1000, 'zero is floored so a client never spins')
  assert.equal(parseRetryAfter('12', now), 12_000)
  assert.equal(parseRetryAfter('Tue, 08 Dec 2026 11:00:00 GMT', now), 1000, 'past dates floor to the minimum')
  assert.equal(parseRetryAfter('99999', now), 300_000)
  assert.equal(parseRetryAfter(null, now), null)
  assert.equal(parseRetryAfter('', now), null)
  assert.equal(parseRetryAfter('-5', now), null)
  assert.equal(parseRetryAfter('soon', now), null)
})

test('(a) a session token is reused for its whole lifetime', async () => {
  const clock = { now: 1_000_000 }
  const fake = fakeLogin({ now: () => clock.now })
  const credentials = holder({ clock, login: fake.login })
  const first = await credentials.token()
  // 100 cycles 30 s apart = 50 minutes, well inside the 54-minute refresh point.
  for (let cycle = 0; cycle < 100; cycle++) {
    clock.now += 30_000
    assert.equal(await credentials.token(), first)
  }
  assert.equal(fake.calls, 1)
})

test('(c) the token is refreshed before it expires: max(60 s, 10% of TTL) early', async () => {
  const clock = { now: 0 }
  const fake = fakeLogin({ now: () => clock.now })
  const credentials = holder({ clock, login: fake.login })
  await credentials.token()
  clock.now = HOUR - 360_001
  await credentials.token()
  assert.equal(fake.calls, 1, 'still more than 10% of the hour left')
  clock.now = HOUR - 360_000
  assert.equal(await credentials.token(), 'svc-token-2')
  assert.equal(fake.calls, 2)

  // Short TTLs use the 60 s floor, but never refresh sooner than half the TTL.
  const shortClock = { now: 0 }
  const short = fakeLogin({ now: () => shortClock.now, ttlMs: 300_000 })
  const shortCredentials = holder({ clock: shortClock, login: short.login })
  await shortCredentials.token()
  shortClock.now = 239_999
  await shortCredentials.token()
  assert.equal(short.calls, 1)
  shortClock.now = 240_000
  await shortCredentials.token()
  assert.equal(short.calls, 2)

  const skewClock = { now: 1_000_000 }
  const skew = fakeLogin({ now: () => skewClock.now, ttlMs: -10_000 })
  const skewCredentials = holder({ clock: skewClock, login: skew.login })
  await skewCredentials.token()
  await skewCredentials.token()
  skewClock.now += 29_999
  await skewCredentials.token()
  assert.equal(skew.calls, 1, 'a skewed or past expires_at must not turn every call into a login')

  const opaqueClock = { now: 0 }
  let opaqueLogins = 0
  const opaque = holder({ clock: opaqueClock, login: async () => ({ token: `opaque-${++opaqueLogins}` }) })
  await opaque.token()
  opaqueClock.now = 10 * HOUR
  assert.equal(await opaque.token(), 'opaque-1', 'no expires_at: reuse until the server rejects it')
})

test('(b) concurrent callers during expiry share one login (single-flight)', async () => {
  const clock = { now: 0 }
  let release
  const gate = new Promise((resolve) => { release = resolve })
  const fake = fakeLogin({ now: () => clock.now })
  const slowLogin = async (...args) => { await gate; return fake.login(...args) }
  const credentials = holder({ clock, login: slowLogin })
  const pending = Array.from({ length: 10 }, () => credentials.token())
  release()
  const tokens = await Promise.all(pending)
  assert.deepEqual(new Set(tokens), new Set(['svc-token-1']))
  assert.equal(fake.calls, 1)

  clock.now = HOUR
  let releaseAgain
  const gateAgain = new Promise((resolve) => { releaseAgain = resolve })
  credentials.loginFn = async (...args) => { await gateAgain; return fake.login(...args) }
  const renewing = Array.from({ length: 10 }, () => credentials.token())
  releaseAgain()
  assert.deepEqual(new Set(await Promise.all(renewing)), new Set(['svc-token-2']))
  assert.equal(fake.calls, 2)
})

test('(d) an auth failure renews once, shared by concurrent failures of the same token', async () => {
  const clock = { now: 0 }
  const fake = fakeLogin({ now: () => clock.now })
  const credentials = holder({ clock, login: fake.login })
  const stale = await credentials.token()
  const renewed = await Promise.all(Array.from({ length: 5 }, () => credentials.renew(stale)))
  assert.deepEqual(new Set(renewed), new Set(['svc-token-2']))
  assert.equal(fake.calls, 2)
  // A late failure report for the already-replaced token does not log in again.
  assert.equal(await credentials.renew(stale), 'svc-token-2')
  assert.equal(fake.calls, 2)
})

test('withSessionToken retries an auth failure exactly once', async () => {
  const clock = { now: 0 }
  const fake = fakeLogin({ now: () => clock.now })
  const credentials = holder({ clock, login: fake.login })
  const seen = []
  const opened = await withSessionToken(credentials, async (token) => {
    seen.push(token)
    if (seen.length === 1) throw Object.assign(new Error('expired'), { code: 'AUTH_REFUSED' })
    return token
  })
  assert.equal(opened, 'svc-token-2')
  assert.deepEqual(seen, ['svc-token-1', 'svc-token-2'])

  await assert.rejects(withSessionToken(credentials, async () => {
    throw Object.assign(new Error('nope'), { code: 'HTTP_401' })
  }), { code: 'HTTP_401' })
  assert.equal(fake.calls, 3, 'one renewal for the failure, never a loop')

  await assert.rejects(withSessionToken(credentials, async () => {
    throw Object.assign(new Error('boom'), { code: 'ECONNRESET' })
  }), { code: 'ECONNRESET' })
  assert.equal(fake.calls, 3, 'transport failures never trigger a login')
})

test('(e) after a 429 no login is attempted before Retry-After plus jitter', async () => {
  const clock = { now: 0 }
  const limited = rateLimited(10_000)
  const fake = fakeLogin({ now: () => clock.now, failWith: (call) => (call === 1 ? limited : null) })
  const credentials = holder({ clock, login: fake.login, random: () => 0.5 })
  await assert.rejects(credentials.token(), (error) => error === limited)
  assert.equal(fake.calls, 1)
  // random 0.5 -> 10 s + 50% of the 20% jitter band = 11 s.
  for (const at of [1, 5_000, 10_999]) {
    clock.now = at
    await assert.rejects(credentials.token(), (error) => error === limited)
  }
  assert.equal(fake.calls, 1, 'calls inside the window fail fast without logging in')
  clock.now = 11_000
  assert.equal(await credentials.token(), 'svc-token-2')
  assert.equal(fake.calls, 2)
})

test('(e) Retry-After jitter stays inside [retryAfter, 1.2 x retryAfter)', async () => {
  for (const random of [() => 0, () => 0.999999]) {
    const clock = { now: 0 }
    const fake = fakeLogin({ now: () => clock.now, failWith: (call) => (call === 1 ? rateLimited(20_000) : null) })
    const credentials = holder({ clock, login: fake.login, random })
    await assert.rejects(credentials.token())
    assert.ok(credentials.blockedUntil >= 20_000, String(credentials.blockedUntil))
    assert.ok(credentials.blockedUntil < 24_000, String(credentials.blockedUntil))
  }
})

test('(e) a still-valid token keeps working while logins are rate limited', async () => {
  const clock = { now: 0 }
  const fake = fakeLogin({ now: () => clock.now, failWith: (call) => (call === 2 ? rateLimited(300_000) : null) })
  const credentials = holder({ clock, login: fake.login, random: () => 0.5 })
  assert.equal(await credentials.token(), 'svc-token-1')
  clock.now = HOUR - 300_000 // inside the refresh margin, not yet expired
  assert.equal(await credentials.token(), 'svc-token-1', 'refresh failed; keep the valid token')
  clock.now += 30_000
  assert.equal(await credentials.token(), 'svc-token-1')
  assert.equal(fake.calls, 2, 'no login attempt inside the Retry-After window')
  clock.now = HOUR + 1 // expired and still inside the window
  await assert.rejects(credentials.token(), { code: LOGIN_RATE_LIMITED })
  assert.equal(fake.calls, 2)
})

test('(f) failed logins back off exponentially with full jitter and reset on success', async () => {
  const clock = { now: 0 }
  let failing = true
  const fake = fakeLogin({
    now: () => clock.now,
    failWith: () => (failing ? Object.assign(new Error('unavailable'), { code: 'HTTP_503' }) : null),
  })
  const credentials = holder({ clock, login: fake.login, random: () => 0.999999 })
  const windows = []
  for (let attempt = 0; attempt < 7; attempt++) {
    await assert.rejects(credentials.token(), { code: 'HTTP_503' })
    windows.push(credentials.blockedUntil - clock.now)
    await assert.rejects(credentials.token(), { code: 'HTTP_503' })
    clock.now = credentials.blockedUntil
  }
  assert.equal(fake.calls, 7, 'one attempt per backoff window')
  assert.deepEqual(windows, [999, 1999, 3999, 7999, 15999, 29999, 29999])
  failing = false
  await credentials.token()
  assert.equal(credentials.failures, 0)
  assert.equal(credentials.blockedUntil, 0)
})

test('caller-supplied tokens and API keys never log in', async () => {
  let logins = 0
  const loginFn = async () => { logins++; return { token: 'x', expires_at: Date.now() + HOUR } }
  for (const auth of [{ token: 'tok' }, { token: 'tok', username: 'svc', password: 'pw' }]) {
    const pool = new CredentialPool(auth, { login: loginFn })
    const credentials = pool.session('http://db/auth/login')
    assert.ok(credentials instanceof StaticCredentials)
    assert.equal(await credentials.token(), 'tok')
    await assert.rejects(withSessionToken(credentials, async () => {
      throw Object.assign(new Error('denied'), { code: 'HTTP_401' })
    }), { code: 'HTTP_401' })
  }
  assert.equal(logins, 0)
  assert.equal(new CredentialPool({}).session('http://db/auth/login'), null)
})

test('the pool keeps one session per login URL; an explicit loginUrl is shared', async () => {
  const pool = new CredentialPool({ username: 'svc', password: 'pw' })
  const derived = pool.session('http://a:5055/auth/login')
  assert.equal(pool.session('http://a:5055/auth/login'), derived)
  assert.notEqual(pool.session('http://b:5055/auth/login'), derived)
  assert.equal(pool.session(() => 'http://a:5055/auth/login'), derived)
  const explicit = new CredentialPool({ username: 'svc', password: 'pw', loginUrl: 'http://login:5055/auth/login' })
  assert.equal(explicit.session('http://a/auth/login'), explicit.session('http://b/auth/login'))
  assert.equal(explicit.session('http://a/auth/login').loginUrl, 'http://login:5055/auth/login')
})

test('(g) tokens rejected right after login back off instead of one login per operation', async () => {
  const clock = { now: 0 }
  const fake = fakeLogin({ now: () => clock.now })
  const credentials = holder({ clock, login: fake.login, random: () => 0.999999 })
  const rejectAll = async () => { throw Object.assign(new Error('denied'), { code: 'HTTP_401' }) }
  for (let op = 0; op < 50; op++) {
    await assert.rejects(withSessionToken(credentials, rejectAll), { code: 'HTTP_401' })
  }
  assert.equal(fake.calls, 2, '50 operations, 2 logins: one immediate retry, then backoff')

  // Each window allows one login; the streak survives successful logins.
  const windows = []
  for (let round = 0; round < 6; round++) {
    clock.now = credentials.blockedUntil
    await assert.rejects(withSessionToken(credentials, rejectAll), { code: 'HTTP_401' })
    windows.push(credentials.blockedUntil - clock.now)
  }
  assert.equal(fake.calls, 8)
  assert.deepEqual(windows, [1999, 3999, 7999, 15999, 29999, 29999])
})

test('(g) a token that outlives the fresh window resets the rejection streak', async () => {
  const clock = { now: 0 }
  const fake = fakeLogin({ now: () => clock.now })
  const credentials = holder({ clock, login: fake.login })
  const first = await credentials.token()
  await credentials.renew(first)
  const second = await credentials.token()
  await assert.rejects(credentials.renew(second, Object.assign(new Error('x'), { code: 'HTTP_401' })), { code: 'HTTP_401' })
  assert.equal(fake.calls, 2)
  clock.now = credentials.blockedUntil
  const third = await credentials.token()
  clock.now += 31_000
  assert.equal(await credentials.token(), third)
  assert.equal(credentials.freshRejections, 0)
  // An old token rejected (e.g. revoked) is renewed at once.
  assert.notEqual(await credentials.renew(third), third)
  assert.equal(fake.calls, 4)
})

test('(h) the session TTL is measured on the server clock when the Date header is present', async () => {
  const serverNow = Date.parse('2026-12-08T12:00:00Z')
  const fetchOk = async () => ({
    ok: true,
    status: 200,
    headers: new Headers({ date: new Date(serverNow).toUTCString() }),
    json: async () => ({ ok: true, token: 'rs_x', username: 'svc', role: 'write', expires_at: serverNow + HOUR }),
  })
  const session = await login('http://db/auth/login', { username: 'svc', password: 'pw' }, { fetch: fetchOk })
  assert.equal(session.serverDateMs, serverNow)

  // Client clock one hour ahead of the server: the token still lives an hour.
  const clock = { now: serverNow + HOUR }
  const credentials = holder({ clock, login: async () => session })
  await credentials.token()
  assert.equal(credentials.current.expiresAt, clock.now + HOUR)
  clock.now += 50 * 60_000
  assert.equal(await credentials.token(), 'rs_x')
})
