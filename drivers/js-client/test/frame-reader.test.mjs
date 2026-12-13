import test from 'node:test'
import assert from 'node:assert/strict'
import * as zlib from 'node:zlib'
import * as core from '../src/redwire-core.js'
import { countFrameCopies, openFrameReader } from './fixtures/frame-reader.mjs'

const frame = (value, size = 32) => core.encodeFrame(
  core.MessageKind.Result, BigInt(value), new Uint8Array(size).fill(value), 0, value,
)

test('frame reader preserves every header/payload split and nonzero view offsets', async () => {
  const { socket, reader } = await openFrameReader(core)
  const bytes = frame(7)
  const padded = new Uint8Array(bytes.length + 6)
  padded.set(bytes, 3)
  const input = padded.subarray(3, -3)
  for (let split = 1; split < bytes.length; split++) {
    const pending = reader.next()
    socket.emit('data', input.subarray(0, split))
    socket.emit('data', input.subarray(split))
    assert.deepEqual(await pending, core.decodeFrame(bytes))
  }
})

test('length and payload decode across single-byte chunks', async () => {
  const { socket, reader } = await openFrameReader(core)
  for (let value = 1; value <= 3; value++) {
    const bytes = frame(value)
    const pending = reader.next()
    for (let offset = 0; offset < bytes.length; offset++) {
      socket.emit('data', bytes.subarray(offset, offset + 1))
    }
    assert.deepEqual(await pending, core.decodeFrame(bytes))
  }
})

test('a large fragmented frame copies the payload once into its own buffer', async () => {
  const { socket, reader } = await openFrameReader(core)
  const bytes = frame(1, 1024 * 1024 - 16)
  const pending = reader.next()
  const copiedBytes = countFrameCopies(() => {
    for (let offset = 0; offset < bytes.length; offset += 1024) {
      socket.emit('data', bytes.subarray(offset, offset + 1024))
    }
  })
  const received = await pending
  const expected = core.decodeFrame(bytes)
  bytes.fill(0)
  assert.deepEqual(received, expected)
  assert.equal(received.payload.buffer.byteLength, received.payload.length)
  assert.ok(copiedBytes <= bytes.length, `copied ${copiedBytes} bytes for ${bytes.length} bytes`)
})

test('a split header and an empty payload leave the next coalesced frame intact', async () => {
  const { socket, reader } = await openFrameReader(core)
  const empty = frame(2, 0)
  const next = frame(3)
  const pending = [reader.next(), reader.next()]
  socket.emit('data', empty.subarray(0, 3))
  socket.emit('data', Buffer.concat([empty.subarray(3), next]))
  assert.deepEqual(await Promise.all(pending), [core.decodeFrame(empty), core.decodeFrame(next)])
})

test('a maximum-size fragmented frame consumes exactly its bytes before the next frame', async () => {
  const { socket, reader } = await openFrameReader(core)
  const size = 16 * 1024 * 1024
  const bytes = frame(4, size - 16)
  const next = frame(5)
  const tail = Buffer.concat([bytes.subarray(-1), next])
  const pending = [reader.next(), reader.next()]
  const copied = countFrameCopies(() => {
    socket.emit('data', bytes.subarray(0, 1))
    socket.emit('data', bytes.subarray(1, -1))
    socket.emit('data', tail)
  })
  const [first, second] = await Promise.all(pending)
  assert.equal(first.consumed, size)
  assert.deepEqual(first.payload, bytes.subarray(16))
  assert.deepEqual(second, core.decodeFrame(next))
  assert.ok(copied <= size + next.length - 16)
})

test('coalesced Buffer frames retain payload ownership and an incomplete trailing frame', async () => {
  const { socket, reader } = await openFrameReader(core)
  const first = frame(1)
  const second = frame(2, 55)
  const third = frame(3)
  const combined = Buffer.concat([first, second, third.subarray(0, 11)])
  const pending = [reader.next(), reader.next()]
  socket.emit('data', combined)
  const received = await Promise.all(pending)
  assert.deepEqual(received, [core.decodeFrame(first), core.decodeFrame(second)])
  const tail = reader.next()
  socket.emit('data', third.subarray(11))
  assert.deepEqual(await tail, core.decodeFrame(third))
  combined.fill(0)
  assert.deepEqual(received, [core.decodeFrame(first), core.decodeFrame(second)])
})

test('buffered frames drain in order when their consumer is paused', async () => {
  const { socket, reader } = await openFrameReader(core)
  for (let i = 0; i < 2048; i++) socket.emit('data', frame(i % 200))
  socket.emit('end')
  for (let i = 0; i < 2048; i++) {
    assert.deepEqual(await reader.next(), core.decodeFrame(frame(i % 200)))
  }
  await assert.rejects(reader.next(), { code: 'CONNECTION_CLOSED' })
})

test('invalid lengths and flags reject all waiting reads and future reads', { timeout: 5000 }, async () => {
  for (const length of [0, 15, 16 * 1024 * 1024 + 1, 0xffffffff, null]) {
    const { socket, reader } = await openFrameReader(core)
    const bytes = frame(1)
    if (length === null) bytes[5] = 0x80
    else new DataView(bytes.buffer).setUint32(0, length, true)
    const code = length === null ? 'FRAME_UNKNOWN_FLAGS' : 'FRAME_INVALID_LENGTH'
    const reads = [reader.next(), reader.next()].map(pending => assert.rejects(pending, { code }))
    socket.emit('data', bytes)
    await Promise.all(reads)
    await assert.rejects(reader.next(), { code })
  }
})

test('EOF rejects partial headers and partial payloads without leaving a read pending', { timeout: 5000 }, async () => {
  for (const event of ['end', 'close']) {
    for (const length of [1, 15, 16, 47]) {
      const { socket, reader } = await openFrameReader(core)
      const pending = assert.rejects(reader.next(), { code: 'CONNECTION_CLOSED' })
      socket.emit('data', frame(1).subarray(0, length))
      socket.emit(event)
      await pending
      await assert.rejects(reader.next(), { code: 'CONNECTION_CLOSED' })
    }
  }
})

test('socket errors reject pending and future reads', { timeout: 5000 }, async () => {
  const { socket, reader } = await openFrameReader(core)
  const error = new Error('probe socket failed')
  const reads = [reader.next(), reader.next()].map(pending => assert.rejects(pending, error))
  socket.emit('data', frame(1).subarray(0, 20))
  socket.emit('error', error)
  await Promise.all(reads)
  await assert.rejects(reader.next(), error)
})

test('compressed input preserves the missing-provider error', async () => {
  const { socket, reader } = await openFrameReader(core)
  const bytes = frame(1)
  bytes[5] = core.Flags.COMPRESSED
  const pending = assert.rejects(reader.next(), { code: 'COMPRESSED_BUT_NO_ZSTD' })
  socket.emit('data', bytes)
  await pending
})

test('fragmented compressed frames preserve decoded payloads', async (context) => {
  if (typeof zlib.zstdCompressSync !== 'function') { context.skip('Native zstd unavailable'); return }
  core.setZstdProvider(zlib)
  try {
    const { socket, reader } = await openFrameReader(core)
    const payload = new Uint8Array(4096).fill(7)
    const bytes = core.encodeFrame(core.MessageKind.Result, 9n, payload, core.Flags.COMPRESSED, 3)
    assert.equal(bytes[5], core.Flags.COMPRESSED)
    const pending = reader.next()
    for (let offset = 0; offset < bytes.length; offset += 3) socket.emit('data', bytes.subarray(offset, offset + 3))
    const received = await pending
    assert.deepEqual(new Uint8Array(received.payload), payload)
    assert.equal(received.streamId, 3)
    assert.equal(received.correlationId, 9n)
  } finally { core.setZstdProvider(null) }
})
