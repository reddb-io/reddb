/**
 * Connection-string parser tests. Guards the legacy `reds://`/`grpc(s)://`
 * branch against the userinfo regression: `reds://user:pass@host:5050` must
 * parse host/port/credentials (a naive `split(':')` made host become `user`
 * and port NaN, so the RedDB Cloud conn string never reached the server).
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import { parseLegacyUrl, parseUri } from '../src/url.js'
import { uriToArgs } from '../src/index.js'

test('memory and temporary URIs select distinct embedded modes', () => {
  assert.deepEqual(uriToArgs('memory://'), ['rpc', '--stdio', '--memory'])
  for (const uri of ['tmp://', 'tmp:']) {
    assert.deepEqual(uriToArgs(uri), ['rpc', '--stdio', '--temporary'])
  }
  assert.throws(() => uriToArgs('tmp://name'))
})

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

test('reds:// with empty host throws', () => {
  assert.throws(() => parseUri('reds://'))
})

test('file:///C:/ drops the slash before the drive letter on Windows only', () => {
  for (const [uri, expected] of [
    ['file:///C:/data/db.rdb', 'C:/data/db.rdb'],
    ['file:///d:/data/db.rdb', 'd:/data/db.rdb'],
    ['file:///C:\\data\\db.rdb', 'C:\\data\\db.rdb'],
  ]) {
    assert.equal(parseLegacyUrl(uri, 'win32').path, expected)
    // `/C:/data` is an ordinary absolute path outside Windows.
    assert.equal(parseLegacyUrl(uri, 'linux').path, uri.slice('file://'.length))
  }
})

test('other file:// paths are unchanged on every platform', () => {
  for (const uriPath of [
    'C:/data/db.rdb',
    'C:\\data\\db.rdb',
    '/tmp/db.rdb',
    '/C/db.rdb',
    'server/share/db.rdb',
    '//server/share/db.rdb',
  ]) {
    for (const platform of ['win32', 'linux', 'darwin']) {
      assert.equal(parseLegacyUrl(`file://${uriPath}`, platform).path, uriPath)
    }
  }
})

test('URIs parse without a process global, as in browsers', () => {
  const descriptor = Object.getOwnPropertyDescriptor(globalThis, 'process')
  const parsed = {}
  delete globalThis.process
  try {
    for (const uri of ['memory://', 'tmp://', 'file:///notes.rdb', 'file:///C:/notes.rdb']) {
      parsed[uri] = parseUri(uri).path
    }
  } finally {
    Object.defineProperty(globalThis, 'process', descriptor)
  }
  assert.deepEqual(parsed, {
    'memory://': undefined,
    'tmp://': 'tmp://',
    'file:///notes.rdb': '/notes.rdb',
    'file:///C:/notes.rdb': '/C:/notes.rdb',
  })
})
