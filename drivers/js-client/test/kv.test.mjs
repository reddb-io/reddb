import { test } from 'node:test'
import assert from 'node:assert/strict'
import { getEventListeners } from 'node:events'

import { connect, KvClient, RedDB } from '../src/index.js'
import { connect as connectBrowser } from '../src/index.browser.js'

function fakeKv(responder) {
  const calls = []
  const client = {
    async call(method, params) {
      calls.push({ method, params })
      return responder?.(method, params) ?? null
    },
  }
  return { kv: new KvClient(client), calls }
}

test('kv.incr uses one query and returns the post-increment count', async () => {
  const calls = []
  const db = new RedDB({
    async call(method, { sql }) {
      calls.push([method, sql])
      return { rows: [{ value: calls.length }] }
    },
  })
  assert.equal(await db.kv.incr('hits'), 1)
  assert.equal(await db.kv('limits').incr("o'brien:3", { expireMs: 120_000 }), 2)
  assert.equal(await db.kv.incr('hits', { collection: 'custom', by: 5, expireMs: 0 }), 3)
  assert.deepEqual(calls, [
    ['query', 'KV INCR kv_default.hits BY 1'],
    ['query', "KV INCR limits.'o''brien:3' BY 1 EXPIRE 120000 ms"],
    ['query', 'KV INCR custom.hits BY 5 EXPIRE 0 ms'],
  ])
})

test('kv.incr rejects invalid amounts and TTLs before issuing a write', async () => {
  const { kv, calls } = fakeKv()
  for (const by of [0, -1, 1.5, '2', null, NaN, Number.MAX_SAFE_INTEGER + 1]) {
    await assert.rejects(kv.incr('x', { by }), { code: 'INVALID_ARGUMENT' })
  }
  for (const expireMs of [-1, 0.5, '123', null, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    await assert.rejects(kv.incr('x', { expireMs }), { code: 'INVALID_ARGUMENT' })
  }
  assert.equal(calls.length, 0)
})

test('kv.incr preserves exact i64 results', async () => {
  for (const value of [{ $int: '9007199254740993' }, 9007199254740993n]) {
    const { kv } = fakeKv(() => ({ rows: [{ value }] }))
    assert.equal(await kv.incr('large'), 9007199254740993n)
  }
})

test('kv.put quotes namespaced keys without rewriting', async () => {
  const { kv, calls } = fakeKv()
  await kv.put('corpus:version', '1.0.0')
  assert.equal(calls[0].method, 'query')
  assert.equal(calls[0].params.sql, "KV PUT kv_default.'corpus:version' = '1.0.0'")
})

test('kv.put preserves supported keys in generated SQL', async () => {
  const { kv, calls } = fakeKv()
  await kv.put('corpus_version', '1.0.0')
  assert.equal(calls[0].method, 'query')
  assert.equal(calls[0].params.sql, "KV PUT kv_default.corpus_version = '1.0.0'")
})

test('kv.get returns stored value and null on miss', async () => {
  const { kv, calls } = fakeKv((_, params) => {
    if (params.sql.endsWith('.missing')) return { rows: [{ value: null }] }
    return { rows: [{ value: '1.0.0' }] }
  })
  assert.equal(await kv.get('corpus_version'), '1.0.0')
  assert.equal(await kv.get('missing'), null)
  assert.deepEqual(calls.map((call) => call.params.sql), [
    'KV GET kv_default.corpus_version',
    'KV GET kv_default.missing',
  ])
})

test('kv.get quotes namespaced keys without rewriting', async () => {
  const { kv, calls } = fakeKv(() => ({ rows: [{ value: '1.0.0' }] }))
  assert.equal(await kv.get('corpus:version'), '1.0.0')
  assert.deepEqual(calls.map((call) => call.params.sql), [
    "KV GET kv_default.'corpus:version'",
  ])
})

test('kv.get supports collection instances and options collection', async () => {
  const calls = []
  const client = {
    async call(method, params) {
      calls.push({ method, params })
      return { rows: [{ value: 'hit' }] }
    },
  }
  await new KvClient(client, 'sessions').get('abc123')
  await new KvClient(client).get('abc123', { collection: 'sessions' })
  assert.deepEqual(calls.map((call) => call.params.sql), [
    'KV GET sessions.abc123',
    'KV GET sessions.abc123',
  ])
})

test('kv.getMany preserves input order', async () => {
  const values = { a: 1, b: null, c: 3 }
  const { kv } = fakeKv((_, params) => {
    const key = params.sql.split('.').at(-1)
    return { rows: [{ value: values[key] }] }
  })
  assert.deepEqual(await kv.getMany(['c', 'a', 'b']), [3, 1, null])
})

const insert = {
  key: 'x', op: 'insert', before: null, after: 1, lsn: 1, committed_at: 1700000000000, dropped_event_count: 0,
}
const update = { ...insert, op: 'update', before: 1, after: 2, lsn: 2 }

function watchBody(...events) {
  return events.map(event => `event: kv\ndata: ${JSON.stringify(event)}\n\n`).join('')
}

function httpKv(kvWatchSignal) {
  return new KvClient({ baseUrl: 'https://unit.invalid', attachAuth: init => init, kvWatchSignal })
}

test('kv.watch resumes exact and prefix reads after a fully filtered page', async t => {
  const first = 9007199254740993n
  const seen = []
  const event = { ...update, key: 'fare42', after: 95, lsn: Number(first + 1n) }
  t.mock.method(globalThis, 'fetch', async (url, init) => {
    const { pathname, search } = new URL(url)
    if (pathname === '/query') return Response.json({ ok: true, rows: [{ value: 1 }] })
    assert.equal(init.method, 'GET')
    assert.equal(init.redirect, 'error')
    assert.equal(init.cache, 'no-store')
    assert.equal(init.headers.get('x-reddb-read-only'), 'true')
    seen.push(pathname + search)
    const empty = search === '?since_lsn=0&limit=2'
    return new Response(empty ? '' : watchBody(event), {
      headers: { 'X-RedDB-Next-LSN': String(empty ? first : first + 2n) },
    })
  })
  for (const [open, watch, key, path] of [
    [connect, 'watch', 'fare42', 'fare42'],
    [connectBrowser, 'watchPrefix', 'fare', 'fare.*'],
  ]) {
    const db = await open('https://unit.invalid', { mode: 'read-only', routing: 'single-endpoint' })
    const kv = db.kv('prices')
    const cursors = []
    const options = { limit: 2, onCursor: lsn => { cursors.push(lsn) } }
    assert.deepEqual(await Array.fromAsync(kv[watch](key, { ...options, sinceLsn: 0 })), [])
    assert.deepEqual(cursors, [first])
    const page = kv[watch](key, { ...options, sinceLsn: cursors[0] })
    assert.deepEqual(await page.next(), { value: event, done: false })
    assert.deepEqual(cursors, [first])
    assert.equal((await page.next()).done, true)
    assert.deepEqual(cursors, [first, first + 2n])
    assert.deepEqual(seen.splice(0), [
      `/collections/prices/kv/${path}/watch?since_lsn=0&limit=2`,
      `/collections/prices/kv/${path}/watch?since_lsn=${first}&limit=2`,
    ])
    await db.close()
    await assert.rejects(kv[watch](key).next(), { code: 'CLOSED' })
  }
})

test('kv.watch does not checkpoint an abandoned batch or guess a missing cursor', async t => {
  const kv = httpKv()
  const options = { onCursor: () => assert.fail('no completed cursor') }
  const body = watchBody(insert, update)
  const fetch = t.mock.method(globalThis, 'fetch', async () => new Response(body))
  fetch.mock.mockImplementationOnce(async () => new Response(body, {
    headers: { 'X-RedDB-Next-LSN': '2' },
  }))
  for await (const change of kv.watch('x', options)) {
    assert.equal(change.lsn, 1)
    break
  }
  assert.deepEqual(await Array.fromAsync(kv.watch('x', options)), [insert, update])
})

test('kv.watch without onCursor still reads legacy events and ignores the cursor header', async t => {
  const kv = httpKv()
  const events = [{ after: 1 }, { lsn: 2 }, { key: 'x', op: 'delete', before: 2 }]
  t.mock.method(globalThis, 'fetch', async () => new Response(watchBody(...events), {
    headers: { 'X-RedDB-Next-LSN': 'ignored' },
  }))
  assert.deepEqual(await Array.fromAsync(kv.watch('x')), events)
})

test('kv.watch releases the close listener before yielding on older runtimes', async t => {
  const closed = new AbortController()
  const kv = httpKv(closed.signal)
  const headers = new Headers({ 'X-RedDB-Next-LSN': '1' })
  t.mock.method(globalThis, 'fetch', async () => ({ status: 200, headers, text: async () => watchBody(insert) }))
  const { withResolvers } = Promise
  const { any } = AbortSignal
  const cursors = []
  try {
    Promise.withResolvers = undefined
    AbortSignal.any = undefined
    const page = kv.watch('x', { onCursor: n => cursors.push(n) })
    assert.deepEqual(await page.next(), { value: insert, done: false })
    assert.equal(getEventListeners(closed.signal, 'abort').length, 0)
    assert.equal((await page.next()).done, true)
    assert.deepEqual(cursors, [1n])
  } finally {
    Promise.withResolvers = withResolvers
    AbortSignal.any = any
  }
})

test('kv.watch refuses to move a local cursor to a different primary', async t => {
  const calls = []
  t.mock.method(globalThis, 'fetch', async url => {
    const { pathname } = new URL(url)
    calls.push(pathname)
    if (pathname === '/query') return Response.json({ ok: true, rows: [{ value: 1 }] })
    if (pathname === '/v1/topology') {
      return Response.json({ version: 1, primary: { addr: 'https://primary.invalid:5555' }, replicas: [] })
    }
    return new Response('', { status: 404 })
  })
  const db = await connect('https://seed.invalid', { routing: 'direct' })
  t.after(() => db.close())
  await assert.rejects(db.kv.watch('x', { sinceLsn: 10n }).next(), { code: 'ROUTING_PINNED' })
  assert.equal(calls.some(path => path.endsWith('/watch')), false)
})

test('kv.watch rejects invalid positions without making a request', async t => {
  const kv = httpKv()
  const request = t.mock.method(globalThis, 'fetch', async () => new Response(''))
  for (const sinceLsn of [-1, 1.5, NaN, Number.MAX_SAFE_INTEGER + 1, -1n, 1n << 64n]) {
    await assert.rejects(kv.watch('x', { sinceLsn }).next(), { code: 'INVALID_ARGUMENT' })
  }
  assert.equal(request.mock.callCount(), 0)
})

test('kv.watch reads the whole CRLF page before saving the last position', async t => {
  const kv = httpKv()
  const last = (1n << 64n) - 1n
  const body = watchBody(
    { ...insert, lsn: Number(last - 1n) },
    { ...update, op: 'delete', after: null, lsn: Number(last) },
  )
  t.mock.method(globalThis, 'fetch', async () => new Response(
    body.replaceAll('\n', '\r\n'),
    { headers: { 'X-RedDB-Next-LSN': String(last) } },
  ))
  const received = []
  const page = kv.watch('x', {
    sinceLsn: last - 2n,
    onCursor: async n => { received.push(n) },
  })
  for await (const event of page) received.push(event.after)
  assert.deepEqual(received, [1, null, last])
})

test('kv.watch cancels the unread body before rejecting malformed or regressing positions', async t => {
  const closed = new AbortController()
  const kv = httpKv(closed.signal)
  const request = t.mock.method(globalThis, 'fetch')
  for (const value of ['', '0xf', '-1', '10', '18446744073709551616']) {
    let cancelled = false
    const body = new ReadableStream({
      async cancel() {
        await new Promise(resolve => setImmediate(resolve))
        cancelled = true
      },
    })
    request.mock.mockImplementationOnce(async () => new Response(body, {
      headers: { 'X-RedDB-Next-LSN': value },
    }))
    const page = kv.watch('x', { sinceLsn: 11, onCursor: () => assert.fail('invalid cursor') })
    await assert.rejects(page.next(), { code: 'INVALID_RESPONSE' })
    assert.equal(cancelled, true)
    assert.equal(getEventListeners(closed.signal, 'abort').length, 0)
  }
})

test('kv.watch leaves a failed page unacknowledged and propagates persistence errors', async t => {
  const kv = httpKv()
  const headers = { 'X-RedDB-Next-LSN': '2' }
  const request = t.mock.method(globalThis, 'fetch', async () => new Response('', { headers }))
  request.mock.mockImplementationOnce(async () => new Response(watchBody(insert) + 'data: {', { headers }))
  const first = kv.watch('x', { onCursor: () => assert.fail('partially decoded page') })
  assert.equal((await first.next()).value.lsn, 1)
  await assert.rejects(first.next(), SyntaxError)
  const retry = kv.watch('x', { onCursor: async () => { throw new Error('checkpoint failed') } })
  await assert.rejects(retry.next(), /checkpoint failed/)
})

test('kv.watch never checkpoints partial HTTP or unfinished SSE pages', async t => {
  const kv = httpKv()
  const headers = { 'X-RedDB-Next-LSN': '2' }
  const request = t.mock.method(globalThis, 'fetch')
  const event = watchBody(insert)
  for (const [status, body, code] of [
    [206, event, 'HTTP_ERROR'],
    [200, event + 'event: kv\n\n', 'INVALID_RESPONSE'],
    [200, event + watchBody(update).slice(0, -1), 'INVALID_RESPONSE'],
  ]) {
    request.mock.mockImplementationOnce(async () => new Response(body, { status, headers }))
    const page = kv.watch('x', { onCursor: () => assert.fail('incomplete page') })
    if (status === 200) assert.equal((await page.next()).value.lsn, 1)
    await assert.rejects(page.next(), { code })
  }
})

test('kv.watch renews a rejected session once on the same HTTP page', async t => {
  let logins = 0
  const tokens = []
  const cursors = []
  t.mock.method(globalThis, 'fetch', async (url, init) => {
    const { pathname, search, host } = new URL(url)
    assert.equal(host, 'unit.invalid:5555')
    if (pathname === '/auth/login') return Response.json({ token: `session-${++logins}` })
    if (pathname === '/query') return Response.json({ ok: true, rows: [{ value: 1 }] })
    assert.equal(pathname + search, '/collections/prices/kv/fare.*/watch?since_lsn=9&limit=2')
    assert.equal(init.redirect, 'error')
    tokens.push(init.headers.get('authorization'))
    if (tokens.length !== 2) return new Response('', { status: 401 })
    return new Response('', { headers: { 'X-RedDB-Next-LSN': '11' } })
  })
  const db = await connectBrowser('https://unit.invalid:5555', {
    routing: 'single-endpoint', auth: { username: 'reader', password: 'test' },
  })
  t.after(() => db.close())
  const watch = () => db.kv('prices').watchPrefix('fare', {
    sinceLsn: 9n, limit: 2, onCursor: n => { cursors.push(n) },
  })
  assert.deepEqual(await Array.fromAsync(watch()), [])
  assert.deepEqual(cursors, [11n])
  await assert.rejects(watch().next(), { code: 'HTTP_401' })
  assert.equal(logins, 3)
  assert.deepEqual(tokens, ['Bearer session-1', 'Bearer session-2', 'Bearer session-2', 'Bearer session-3'])
  assert.deepEqual(cursors, [11n])
})

test('kv.watch reports a rejected static token without retrying or saving a cursor', async t => {
  const attempts = []
  t.mock.method(globalThis, 'fetch', async (url, init) => {
    const { pathname } = new URL(url)
    if (pathname === '/query') return Response.json({ ok: true, rows: [{ value: 1 }] })
    attempts.push([pathname, init.headers.get('authorization')])
    return new Response('', { status: 401 })
  })
  const db = await connect('https://unit.invalid', {
    routing: 'single-endpoint', auth: { token: 'test-token' },
  })
  t.after(() => db.close())
  const page = db.kv.watch('x', { onCursor: () => assert.fail('rejected page') })
  await assert.rejects(page.next(), { code: 'HTTP_401' })
  assert.deepEqual(attempts, [['/collections/kv_default/kv/x/watch', 'Bearer test-token']])
})

test('kv.watch rejects malformed events without yielding or checkpointing them', async t => {
  const kv = httpKv()
  const request = t.mock.method(globalThis, 'fetch')
  const cursors = []
  for (const invalid of [
    null, [], {}, 'change', 1, { error: 'failed' }, { after: 1 }, { lsn: 2, error: 'failed' },
    ...Object.keys(update).map(field => ({ ...update, [field]: undefined })),
    { ...update, key: 1 }, { ...update, op: 'other' },
    { ...update, lsn: -1 }, { ...update, lsn: '2' }, { ...update, lsn: 1e21 },
    { ...update, committed_at: null }, { ...update, dropped_event_count: 1.5 },
  ]) {
    const body = watchBody(insert, invalid)
    request.mock.mockImplementationOnce(async () => new Response(body, {
      headers: { 'X-RedDB-Next-LSN': '2' },
    }))
    const page = kv.watch('x', { onCursor: n => cursors.push(n) })
    assert.deepEqual(await page.next(), { value: insert, done: false })
    await assert.rejects(page.next(), { code: 'INVALID_RESPONSE' }, JSON.stringify(invalid))
  }
  assert.deepEqual(cursors, [])
})

test('kv.watch close during an empty response body prevents checkpointing', async t => {
  const reading = Promise.withResolvers()
  const body = Promise.withResolvers()
  const cursors = []
  t.mock.method(globalThis, 'fetch', async (url, init) => {
    if (new URL(url).pathname === '/query') return Response.json({ ok: true, rows: [{ value: 1 }] })
    const response = new Response('', { headers: { 'X-RedDB-Next-LSN': '7' } })
    response.text = () => {
      reading.resolve(init.signal)
      return body.promise
    }
    return response
  })
  const db = await connect('https://unit.invalid', { routing: 'single-endpoint' })
  const page = db.kv.watch('x', { onCursor: n => cursors.push(n) })
  const pending = assert.rejects(page.next(), { code: 'CLOSED' })
  const signal = await reading.promise
  await db.close()
  assert.equal(signal.aborted, true)
  body.resolve('')
  await pending
  assert.deepEqual(cursors, [])
})

test('kv.watch close after a yield prevents further events and the final checkpoint', async t => {
  const cursors = []
  t.mock.method(globalThis, 'fetch', async url => {
    if (new URL(url).pathname === '/query') return Response.json({ ok: true, rows: [{ value: 1 }] })
    return new Response(watchBody(insert, update), {
      headers: { 'X-RedDB-Next-LSN': '2' },
    })
  })
  for (const count of [1, 2]) {
    const db = await connectBrowser('https://unit.invalid', { routing: 'single-endpoint' })
    const page = db.kv.watchPrefix('x', { onCursor: n => cursors.push(n) })
    for (let i = 1; i <= count; i++) assert.equal((await page.next()).value.lsn, i)
    await db.close()
    await assert.rejects(page.next(), { code: 'CLOSED' })
  }
  assert.deepEqual(cursors, [])
})

for (const delay of ['401', '401 body cancellation', 'renewal']) {
  test(`kv.watch close during a delayed ${delay} prevents further logins and retries`, async t => {
    const started = Promise.withResolvers()
    const resume = Promise.withResolvers()
    let logins = 0
    let watches = 0
    const cursors = []
    t.mock.method(globalThis, 'fetch', async url => {
      const { pathname } = new URL(url)
      if (pathname === '/query') return Response.json({ ok: true, rows: [{ value: 1 }] })
      if (pathname === '/auth/login') {
        logins++
        if (logins === 2 && delay === 'renewal') {
          started.resolve()
          await resume.promise
        }
        return Response.json({ token: `session-${logins}` })
      }
      watches++
      if (delay === '401') {
        started.resolve()
        await resume.promise
      }
      if (delay === '401 body cancellation') {
        return new Response(new ReadableStream({
          cancel() {
            started.resolve()
            return resume.promise
          },
        }), { status: 401 })
      }
      return new Response('', { status: 401 })
    })
    const db = await connectBrowser('https://unit.invalid', {
      routing: 'single-endpoint', auth: { username: 'reader', password: 'test' },
    })
    const page = db.kv.watch('x', { onCursor: n => cursors.push(n) })
    const pending = assert.rejects(page.next(), { code: 'CLOSED' })
    await started.promise
    await db.close()
    resume.resolve()
    await pending
    await new Promise(resolve => setImmediate(resolve))
    assert.equal(logins, delay === 'renewal' ? 2 : 1)
    assert.equal(watches, 1)
    assert.deepEqual(cursors, [])
  })
}

test('kv.watch return cancels a pending next without waiting for a response or checkpointing', async t => {
  const started = Promise.withResolvers()
  const response = Promise.withResolvers()
  const cursors = []
  t.mock.method(globalThis, 'fetch', async (url, init) => {
    started.resolve(init.signal)
    return response.promise
  })
  const closed = new AbortController()
  const kv = httpKv(closed.signal)
  const page = kv.watch('x', { onCursor: n => cursors.push(n) })
  const pending = page.next()
  const signal = await started.promise
  const stopped = page.return('stopped')
  assert.equal(signal.aborted, true)
  assert.deepEqual(await pending, { value: undefined, done: true })
  assert.deepEqual(await stopped, { value: 'stopped', done: true })
  assert.equal(getEventListeners(closed.signal, 'abort').length, 0)
  response.resolve(new Response('', { headers: { 'X-RedDB-Next-LSN': '7' } }))
  await new Promise(resolve => setImmediate(resolve))
  assert.deepEqual(cursors, [])
})
