import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import test from 'node:test'
import { FrameReader, MessageKind } from '../src/redwire.js'
import { countFrameCopies } from '../../js-client/test/fixtures/frame-reader.mjs'

function frame(size) {
  const bytes = new Uint8Array(size)
  new DataView(bytes.buffer).setUint32(0, size, true)
  bytes[4] = MessageKind.Result
  bytes.fill(42, 16)
  return bytes
}

test('the legacy reader waits for a complete frame before joining fragments', async () => {
  const socket = new EventEmitter()
  const reader = new FrameReader(socket)
  const bytes = frame(1024 * 1024)
  const pending = reader.next()
  const copied = countFrameCopies(() => {
    for (let pos = 0; pos < bytes.length; pos += 16384) {
      socket.emit('data', bytes.subarray(pos, pos + 16384))
    }
  })
  assert.deepEqual((await pending).payload, bytes.subarray(16))
  assert.ok(copied <= 2 * bytes.length, `copied ${copied} bytes`)
})

test('the legacy reader drains complete frames and rejects a truncated tail', async () => {
  const socket = new EventEmitter()
  const reader = new FrameReader(socket)
  const bytes = frame(48)
  const first = reader.next()
  socket.emit('data', bytes.subarray(0, 2))
  socket.emit('data', Buffer.concat([bytes.subarray(2), bytes.subarray(0, 20)]))
  assert.deepEqual((await first).payload, bytes.subarray(16))
  const pending = assert.rejects(reader.next(), { code: 'CONNECTION_CLOSED' })
  socket.emit('end')
  await pending
  await assert.rejects(reader.next(), { code: 'CONNECTION_CLOSED' })
})
