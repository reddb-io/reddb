import { RedDBError } from './protocol.js'
import { connectRedwireOverSocket } from './redwire-core.js'

export const REDWIRE_WS_PATH = '/redwire'

export const REDWIRE_WS_SUBPROTOCOL = 'reddb.redwire.v1'

function toBytes(data) {
  if (data instanceof ArrayBuffer) return new Uint8Array(data)
  if (ArrayBuffer.isView(data)) {
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength)
  }
  return null
}

export class WebSocketDuplex {
  constructor(ws) {
    this.ws = ws
    this._handlers = { data: [], error: [], end: [], close: [] }
    this._closed = false

    if ('binaryType' in ws) ws.binaryType = 'arraybuffer'

    ws.addEventListener('message', (ev) => {
      const bytes = toBytes(ev.data)
      if (bytes) this._emit('data', bytes)
    })
    ws.addEventListener('error', () => {
      this._emit('error', new RedDBError('WS_TRANSPORT', 'redwire websocket transport error'))
    })
    ws.addEventListener('close', () => {
      if (this._closed) return
      this._closed = true
      this._emit('close')
    })
  }

  on(event, cb) {
    if (this._handlers[event]) this._handlers[event].push(cb)
    return this
  }

  _emit(event, arg) {
    for (const cb of this._handlers[event] ?? []) cb(arg)
  }

  write(bytes, cb) {
    try {
      this.ws.send(bytes)
      if (cb) cb()
    } catch (err) {
      if (cb) cb(err)
      else this._emit('error', err)
    }
    return true
  }

  end() {
    this._closed = true
    try {
      this.ws.close()
    } catch {
    }
  }
}

function waitOpen(ws) {
  return new Promise((resolve, reject) => {
    if (ws.readyState === 1 /* OPEN */) {
      resolve()
      return
    }
    const cleanup = () => {
      ws.removeEventListener('open', onOpen)
      ws.removeEventListener('error', onErr)
      ws.removeEventListener('close', onClose)
    }
    const onOpen = () => {
      cleanup()
      resolve()
    }
    const onErr = () => {
      cleanup()
      reject(new RedDBError('WS_CONNECT_FAILED', 'redwire websocket failed to open'))
    }
    const onClose = () => {
      cleanup()
      reject(new RedDBError('WS_CONNECT_FAILED', 'redwire websocket closed before opening'))
    }
    ws.addEventListener('open', onOpen)
    ws.addEventListener('error', onErr)
    ws.addEventListener('close', onClose)
  })
}

export async function connectRedwireWs(opts = {}) {
  const { url, auth, clientName, subprotocol = REDWIRE_WS_SUBPROTOCOL } = opts

  if (opts.socket) {
    return await connectRedwireOverSocket(opts.socket, {
      auth,
      clientName,
      readOnly: opts.readOnly === true,
    })
  }

  const WS = opts.WebSocketImpl ?? globalThis.WebSocket
  if (typeof WS !== 'function') {
    throw new RedDBError(
      'NO_WEBSOCKET',
      'no global WebSocket in this runtime; pass opts.WebSocketImpl',
    )
  }
  if (typeof url !== 'string' || !(url.startsWith('wss://') || url.startsWith('ws://'))) {
    throw new RedDBError(
      'WEBSOCKET_URL_REQUIRED',
      `redwire websocket requires a ws:// or wss:// url, got '${url}'`,
    )
  }

  const ws = new WS(url, subprotocol)
  if ('binaryType' in ws) ws.binaryType = 'arraybuffer'
  const abort = () => ws.close()
  if (opts.signal?.aborted) { abort(); throw new RedDBError('CLOSED', 'connection cancelled') }
  opts.signal?.addEventListener('abort', abort, { once: true })
  try { await waitOpen(ws) }
  finally { opts.signal?.removeEventListener('abort', abort) }

  const duplex = new WebSocketDuplex(ws)
  return await connectRedwireOverSocket(duplex, {
    auth,
    clientName,
    signal: opts.signal,
    readOnly: opts.readOnly === true,
  })
}
