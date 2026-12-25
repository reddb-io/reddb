/**
 * Connection-string parser tests. Guards the legacy `reds://`/`grpc(s)://`
 * branch against the userinfo regression: `reds://user:pass@host:5050` must
 * parse host/port/credentials (a naive `split(':')` made host become `user`
 * and port NaN, so the RedDB Cloud conn string never reached the server).
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import { parseUri } from '../src/core/url.js'

test('reds:// with userinfo parses host, port and credentials', () => {
  const p = parseUri('reds://admin:s3cr%40t@db1.org1.db.reddb.io:5050')
  assert.equal(p.kind, 'reds')
  assert.equal(p.host, 'db1.org1.db.reddb.io')
  assert.equal(p.port, 5050)
  assert.equal(p.username, 'admin')
  assert.equal(p.password, 's3cr@t')
})

test('reds:// without userinfo keeps legacy behaviour (default port)', () => {
  const p = parseUri('reds://db1.org1.db.reddb.io')
  assert.equal(p.kind, 'reds')
  assert.equal(p.host, 'db1.org1.db.reddb.io')
  assert.equal(p.port, 5050)
  assert.equal(p.username, undefined)
  assert.equal(p.password, undefined)
})

test('reds:// carries token and loginUrl query params', () => {
  const p = parseUri('reds://host:5050?token=sk-abc&loginUrl=https%3A%2F%2Fapi.example%2Flogin')
  assert.equal(p.token, 'sk-abc')
  assert.equal(p.loginUrl, 'https://api.example/login')
})

test('grpc:// and grpcs:// keep legacy host/port behaviour', () => {
  const g = parseUri('grpc://localhost:55055')
  assert.equal(g.kind, 'grpc')
  assert.equal(g.host, 'localhost')
  assert.equal(g.port, 55055)

  const gs = parseUri('grpcs://remote.example')
  assert.equal(gs.kind, 'grpcs')
  assert.equal(gs.host, 'remote.example')
  assert.equal(gs.port, 55555)
})

test('grpcs:// with userinfo parses credentials too', () => {
  const p = parseUri('grpcs://user:pw@remote.example:55555')
  assert.equal(p.host, 'remote.example')
  assert.equal(p.port, 55555)
  assert.equal(p.username, 'user')
  assert.equal(p.password, 'pw')
})

test('reds:// with empty host throws', () => {
  assert.throws(() => parseUri('reds://'))
})

test('red:// canonical with userinfo still parses (regression lock)', () => {
  const p = parseUri('red://admin:pw@host:5050')
  assert.equal(p.kind, 'red')
  assert.equal(p.host, 'host')
  assert.equal(p.port, 5050)
  assert.equal(p.username, 'admin')
  assert.equal(p.password, 'pw')
})

test('wss:// parses as browser RedWire WebSocket with TLS defaults', () => {
  const p = parseUri('wss://admin:s3cr%40t@mydb.db.reddb.io?token=sk-abc&api_key=ak-xyz')
  assert.equal(p.kind, 'redwss')
  assert.equal(p.host, 'mydb.db.reddb.io')
  assert.equal(p.port, 443)
  assert.equal(p.tls, true)
  assert.equal(p.username, 'admin')
  assert.equal(p.password, 's3cr@t')
  assert.equal(p.token, 'sk-abc')
  assert.equal(p.apiKey, 'ak-xyz')
})

test('ws:// parses as browser RedWire WebSocket with plaintext defaults', () => {
  const p = parseUri('ws://localhost')
  assert.equal(p.kind, 'redws')
  assert.equal(p.host, 'localhost')
  assert.equal(p.port, 80)
  assert.equal(p.tls, false)
})

test('red+ws:// and red+wss:// remain supported aliases', () => {
  const ws = parseUri('red+ws://dev.example:8080')
  assert.equal(ws.kind, 'redws')
  assert.equal(ws.host, 'dev.example')
  assert.equal(ws.port, 8080)
  assert.equal(ws.tls, false)

  const wss = parseUri('red+wss://prod.example')
  assert.equal(wss.kind, 'redwss')
  assert.equal(wss.host, 'prod.example')
  assert.equal(wss.port, 443)
  assert.equal(wss.tls, true)
})

test('tls=true and tls=1 choose the TLS transport for every scheme', () => {
  for (const [scheme, kind] of [['red', 'reds'], ['grpc', 'grpcs'], ['http', 'https'], ['ws', 'redwss']]) {
    for (const value of ['true', '1', 'TRUE']) {
      const p = parseUri(`${scheme}://db.example:7000?tls=${value}`)
      assert.equal(p.kind, kind)
      assert.equal(p.port, 7000)
    }
    assert.notEqual(parseUri(`${scheme}://db.example:7000?tls=false`).kind, kind)
  }
  assert.equal(parseUri('reds://db.example?tls=false').kind, 'reds')
  assert.equal(parseUri('red://db.example:5443?proto=redwires').kind, 'reds')
  assert.equal(parseUri('http://db.example?tls=true').port, parseUri('https://db.example').port)
})

test('sslmode chooses the TLS transport, except disable', () => {
  for (const mode of ['require', 'verify-ca', 'verify-full', 'Verify-Full']) {
    assert.equal(parseUri(`red://db.example?sslmode=${mode}`).kind, 'reds')
    assert.equal(parseUri(`http://db.example?sslmode=${mode}`).kind, 'https')
  }
  assert.equal(parseUri('red://db.example?sslmode=disable').kind, 'red')
  assert.equal(parseUri('reds://db.example?sslmode=disable').kind, 'reds')
  assert.throws(() => parseUri('red://db.example?sslmode=verify_full'), { code: 'INVALID_URI' })
})

test('an unknown proto is an error for every scheme, and a TLS proto means TLS', () => {
  for (const scheme of ['red', 'reds', 'grpc', 'http', 'ws']) {
    assert.throws(() => parseUri(`${scheme}://db.example?proto=redss`), { code: 'UNSUPPORTED_PROTO' })
  }
  assert.equal(parseUri('http://db.example?proto=https').kind, 'https')
  assert.equal(parseUri('reds://db.example?proto=red').kind, 'reds')
})

test('ca, cert and key need TLS', () => {
  for (const name of ['ca', 'cert', 'key']) {
    for (const [scheme, kind] of [['red', 'reds'], ['grpc', 'grpcs'], ['http', 'https'], ['ws', 'redwss']]) {
      const uri = `${scheme}://db.example?${name}=/x.pem`
      assert.throws(() => parseUri(uri), { code: 'INVALID_URI' })
      assert.equal(parseUri(`${uri}&tls=true`).kind, kind)
      assert.equal(parseUri(uri, true).kind, kind)
    }
    assert.equal(parseUri(`reds://db.example?${name}=/x.pem`).kind, 'reds')
  }
})

test('an unknown tls value is an error', () => {
  for (const value of ['yes', 'ture', '', 'require']) {
    assert.throws(() => parseUri(`red://db.example:5050?tls=${value}`), { code: 'INVALID_URI' })
  }
})
