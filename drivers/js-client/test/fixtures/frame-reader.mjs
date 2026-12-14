// Scripted anonymous handshake; the production reader handles every data event.
export async function openFrameReader(core) {
  const listeners = new Map()
  const socket = {
    on(event, listener) {
      if (!listeners.has(event)) listeners.set(event, [])
      listeners.get(event).push(listener)
    },
    emit(event, value) {
      for (const listener of listeners.get(event) ?? []) listener(value)
    },
    write(bytes, done) {
      if (bytes.length > 2) {
        const frame = core.decodeFrame(bytes)
        const kind = frame.kind === core.MessageKind.Hello
          ? core.MessageKind.HelloAck : core.MessageKind.AuthOk
        const payload = new TextEncoder().encode(JSON.stringify({ auth: 'anonymous', features: 0 }))
        const reply = core.encodeFrame(kind, frame.correlationId, payload)
        queueMicrotask(() => socket.emit('data', reply))
      }
      done()
    },
    end() { socket.emit('end') },
  }
  const client = await core.connectRedwireOverSocket(socket)
  return { socket, reader: client.reader }
}

// Include the decoder's owned payload copy. Instrument only the synchronous receive path.
export function countFrameCopies(run) {
  const { set, slice } = Uint8Array.prototype
  let copiedBytes = 0
  Uint8Array.prototype.set = function (source, offset) {
    copiedBytes += source.byteLength
    return set.call(this, source, offset)
  }
  Uint8Array.prototype.slice = function (start, end) {
    const result = slice.call(this, start, end)
    copiedBytes += result.byteLength
    return result
  }
  try { run() } finally {
    Uint8Array.prototype.set = set
    Uint8Array.prototype.slice = slice
  }
  return copiedBytes
}
