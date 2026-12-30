import assert from 'node:assert/strict'
import test from 'node:test'
import { parse, parseFragment } from 'parse5'

test('malformed surrogate pairs do not crash docs HTML parsing', () => {
  const malformed = String.fromCharCode(0xDC00, 0xDC00)
  assert.doesNotThrow(() => parse(malformed))
  assert.doesNotThrow(() => parseFragment(malformed))
})
