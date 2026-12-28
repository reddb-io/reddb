import assert from 'node:assert/strict'
import { test } from 'node:test'

import { connect, RedDB, RedDBError, TimeSeriesClient } from '../src/index.js'
import { resolveNativeAddon } from '../src/native-engine.js'

const start = 1_796_601_600_000_000_001n
const window = { from: start, to: start + 2n }
const sample = { metric: 'cpu.usage', timestamp: start, value: 1.25, tags: { host: "srv'a" } }

function fakeSeries(...results) {
  const calls = []
  const db = new RedDB({
    async call(method, params) {
      calls.push({ method, ...params })
      return results.shift() ?? { rows: [] }
    },
  })
  return { series: db.timeseries, calls }
}

test('timeseries.write binds one multi-row insert with exact integer envelopes', async () => {
  const { series, calls } = fakeSeries({ affected: 2 })
  assert.ok(series instanceof TimeSeriesClient)
  assert.deepEqual(await series.write('metrics', []), { affected: 0 })
  const second = { metric: "disk's load", timestamp: 1n << 63n, value: 0 }
  assert.deepEqual(await series.write('metrics', [sample, second]), { affected: 2 })
  assert.deepEqual(calls, [{
    method: 'query',
    sql: 'INSERT INTO metrics (metric, value, tags, timestamp) VALUES ($1, $2, $3, $4), ($5, $6, $7, $8)',
    params: [
      sample.metric, sample.value, sample.tags, { $int: String(start) },
      second.metric, 0, {}, { $uint: String(second.timestamp) },
    ],
  }])
})

test('range and latest bind filters and return only typed sample fields', async () => {
  const { series, calls } = fakeSeries(
    { rows: [{ ...sample, timestamp: { $uint: String(start) }, rid: 4, red_kind: 'timeseries' }] },
    { rows: [{ metric: 'load', value: 4, timestamp: 0, rid: 3 }] },
  )
  const filter = { ...window, metric: sample.metric, tags: { ...sample.tags, region: 'eu' } }
  assert.deepEqual(await series.range('metrics', { ...filter, limit: 2 }), [sample])
  assert.deepEqual(calls[0], {
    method: 'query',
    sql: 'SELECT metric, value, tags, timestamp, rid FROM metrics WHERE metric = $1 ' +
      'AND timestamp >= $2 AND timestamp < $3 AND tags.host = $4 AND tags.region = $5 ' +
      'ORDER BY timestamp ASC, rid ASC LIMIT $6',
    params: [sample.metric, { $int: String(start) }, { $int: String(window.to) }, sample.tags.host, 'eu', 2],
  })
  assert.deepEqual(await series.latest('metrics'), { metric: 'load', value: 4, timestamp: 0n, tags: {} })
  assert.equal(await series.latest('metrics', filter), null)
  assert.match(calls[2].sql, /ORDER BY timestamp DESC, rid DESC LIMIT 1$/)
  assert.deepEqual(calls[2].params, calls[0].params.slice(0, -1))
})

test('stream fetches pages on demand and breaks ties with an exact row ID', async () => {
  const rid = { $uint: '9223372036854775810' }
  const { series, calls } = fakeSeries(
    { rows: [{ ...sample, timestamp: { $uint: String(start) }, rid }] },
    { rows: [{ ...sample, value: 2, rid: 5, timestamp: { $uint: String(start + 1n) } }] },
  )
  const stream = series.stream('metrics', { ...window, batchSize: 1 })
  assert.equal(calls.length, 0)
  assert.deepEqual((await stream.next()).value, sample)
  assert.equal(calls.length, 1)
  assert.equal((await stream.next()).value.value, 2)
  await stream.return()
  assert.equal(calls.length, 2)
  assert.match(calls[1].sql, /AND \(timestamp > \$3 OR \(timestamp = \$3 AND rid > \$4\)\)/)
  assert.deepEqual(calls[1].params.slice(2), [{ $int: String(start) }, rid, 1])
})

test('stream rejects a repeated or overlapping page before yielding more points', async () => {
  const first = { ...sample, rid: { $uint: '9223372036854775810' } }
  const second = { ...sample, rid: { $uint: '9223372036854775811' }, value: 2 }
  const later = { ...sample, timestamp: start + 1n, rid: 1 }
  for (const rows of [[first, second], [second, later], [first]]) {
    const { series, calls } = fakeSeries({ rows: [first, second] }, { rows })
    const stream = series.stream('metrics', { ...window, batchSize: 2 })
    assert.deepEqual((await stream.next()).value, sample)
    assert.deepEqual((await stream.next()).value, { ...sample, value: 2 })
    await assert.rejects(stream.next(), { code: 'INVALID_RESPONSE' })
    assert.deepEqual(calls[1].params.slice(2), [{ $int: String(start) }, second.rid, 2])
    assert.equal(calls.length, 2)
  }
})

test('stream validates every cursor in a page before yielding its first point', async () => {
  const first = { ...sample, rid: 2 }
  const badIds = [undefined, null, '3', 3.5, -1, Number.MAX_SAFE_INTEGER + 1, 1n << 64n, 2n, 1]
  for (const rows of [
    ...badIds.map((rid) => [first, { ...sample, rid }]),
    [first, { ...sample, rid: 3, timestamp: start - 1n }],
    [first, { ...sample, rid: 3, timestamp: Number(start) }],
    [first, { ...sample, rid: 3 }, { ...sample, rid: 4 }],
    null,
  ]) {
    const { series, calls } = fakeSeries({ rows })
    const stream = series.stream('metrics', { ...window, batchSize: 2 })
    await assert.rejects(stream.next(), { code: 'INVALID_RESPONSE' })
    assert.equal(calls.length, 1)
  }
})

test('invalid identifiers, samples, windows and page sizes fail before dispatch', async () => {
  const { series, calls } = fakeSeries()
  const invalid = (err) => err instanceof RedDBError && err.code === 'INVALID_ARGUMENT'
  const badName = (err) => err instanceof RedDBError && err.code === 'INVALID_IDENTIFIER'
  await assert.rejects(series.write('metrics; SELECT 1', [sample]), badName)
  await assert.rejects(series.write('metrics', Array(16_385).fill(sample)), invalid)
  await assert.rejects(series.write('metrics', [{ ...sample, tags: { 'bad.key': 'a' } }]), badName)
  await assert.rejects(series.latest('metrics', { tags: { 'x.y': 'a' } }), badName)
  await assert.rejects(series.latest('metrics', { tags: { ready: true } }), invalid)
  await assert.rejects(series.range('metrics', { ...window, tags: { 'host OR true': 'a' } }), badName)
  for (const patch of [
    { timestamp: -1n }, { timestamp: Number(start) }, { timestamp: 1.5 },
    { value: Infinity }, { metric: '' }, { tags: { host: 4 } },
  ]) {
    await assert.rejects(series.write('metrics', [sample, { ...sample, ...patch }]), invalid)
  }
  await assert.rejects(series.range('metrics', { from: start }), invalid)
  await assert.rejects(series.latest('metrics', { to: start }), invalid)
  await assert.rejects(series.latest('metrics', 'cpu'), invalid)
  await assert.rejects(series.range('metrics', { from: start, to: start }), invalid)
  await assert.rejects(series.range('metrics', { ...window, limit: 1.5 }), invalid)
  await assert.rejects(series.stream('metrics', { ...window, batchSize: 0 }).next(), invalid)
  await assert.rejects(series.stream('metrics', { ...window, batchSize: 10_001 }).next(), invalid)
  assert.equal(calls.length, 0)
})

test('native reads preserve JSON tags inserted through SQL', {
  skip: resolveNativeAddon() ? false : 'no reddb.node (set REDDB_NATIVE_ADDON)',
}, async () => {
  const db = await connect('memory://')
  try {
    await db.query('CREATE TIMESERIES metrics')
    const tags = { cores: 4, ready: false, meta: { labels: ['cpu', null] } }
    await db.query(
      'INSERT INTO metrics (metric, value, tags, timestamp) VALUES ($1, $2, $3, $4)',
      [sample.metric, sample.value, tags, start],
    )
    const point = { ...sample, tags }
    assert.deepEqual(await db.timeseries.range('metrics', window), [point])
    assert.deepEqual(await db.timeseries.latest('metrics'), point)
    assert.deepEqual(await Array.fromAsync(db.timeseries.stream('metrics', window)), [point])
  } finally {
    await db.close()
  }
})

test('native series preserve nanosecond boundaries and equal timestamps across pages', {
  skip: resolveNativeAddon() ? false : 'no reddb.node (set REDDB_NATIVE_ADDON)',
}, async () => {
  const db = await connect('memory://')
  try {
    await db.query('CREATE TIMESERIES metrics')
    const next = { ...sample, value: 2, timestamp: start + 1n }
    const tie = { ...next, value: 3 }
    const points = [
      next, sample, tie,
      { ...sample, timestamp: start - 1n },
      { ...sample, timestamp: window.to },
      { ...sample, metric: 'mem' },
      { ...sample, tags: { host: 'other' } },
    ]
    const filter = { ...window, metric: sample.metric, tags: sample.tags }
    assert.deepEqual(await db.timeseries.write('metrics', points), { affected: points.length })
    assert.deepEqual(await db.timeseries.range('metrics', { ...filter, limit: 2 }), [sample, next])
    assert.deepEqual(await db.timeseries.latest('metrics', filter), tie)
    assert.equal(await db.timeseries.latest('metrics', { tags: { host: 'missing' } }), null)
    const stream = db.timeseries.stream('metrics', { ...filter, batchSize: 2 })
    assert.deepEqual(await Array.fromAsync(stream), [sample, next, tie])
  } finally {
    await db.close()
  }
})
