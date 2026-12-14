// The same PostgreSQL send-function bytes are decoded by the Rust parity
// test. Exercise the shipped JS encoder without a database or npm install.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { encodeValue } from '../../drivers/js-client/src/redwire-core.js'

const path = new URL('../../testdata/conformance/redwire/params/pgwire.json', import.meta.url)
const vectors = JSON.parse(readFileSync(path, 'utf8'))

function parameter(oid, bytes) {
  if (bytes === null) return null
  const text = typeof bytes === 'string'
  switch (oid) {
    case 16:
      assert.ok(text ? ['t', 'f'].includes(bytes) : bytes.length === 1 && bytes[0] <= 1)
      return text ? bytes === 't' : bytes[0] === 1
    case 17:
      if (!text) return bytes
      assert.match(bytes, /^\\x([0-9a-f]{2})*$/)
      return Buffer.from(bytes.slice(2), 'hex')
    case 20: return text ? BigInt(bytes) : bytes.readBigInt64BE()
    case 21: return text ? Number(bytes) : bytes.readInt16BE()
    case 23: return text ? Number(bytes) : bytes.readInt32BE()
    case 25: return text ? bytes : new TextDecoder('utf-8', { fatal: true }).decode(bytes)
    case 26: return text ? Number(bytes) : bytes.readUInt32BE()
    case 700: return text ? Math.fround(Number(bytes)) : bytes.readFloatBE()
    case 701: return text ? Number(bytes) : bytes.readDoubleBE()
    case 2950: {
      if (text) return { $uuid: bytes }
      const hex = bytes.toString('hex')
      return { $uuid: hex.replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/, '$1-$2-$3-$4-$5') }
    }
    default: assert.fail('Unhandled PostgreSQL OID ' + oid)
  }
}

test('PostgreSQL text and binary fields agree with the JS RedWire encoder', () => {
  assert.ok(vectors.length > 0)
  for (const { oid, text, pg_hex, redwire_hex } of vectors) {
    const bytes = pg_hex === null ? null : Buffer.from(pg_hex, 'hex')
    if (bytes !== null) assert.equal(bytes.toString('hex'), pg_hex)
    for (const [format, value] of [['text', text], ['binary', bytes]]) {
      const actual = Buffer.from(encodeValue(parameter(oid, value))).toString('hex')
      assert.equal(actual, redwire_hex, format + ' OID ' + oid + ', value ' + JSON.stringify(text))
    }
  }
})
