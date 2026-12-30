import {
  connectRedwireOverSocket,
  setZstdProvider,
} from './redwire-core.js'

export {
  MessageKind,
  Features,
  ValueTag,
  BinaryTag,
  Flags,
  RedWireClient,
  decodeResultPayload,
  encodeQueryWithParams,
  encodeValue,
  connectRedwireOverSocket,
  setZstdProvider,
} from './redwire-core.js'

let _zstdLoaded = false
async function ensureZstd() {
  if (_zstdLoaded) return
  _zstdLoaded = true
  try {
    const zlib = await import('node:zlib')
    if (typeof zlib.zstdCompressSync === 'function') {
      setZstdProvider(zlib)
    }
  } catch {
  }
}

export async function connectRedwire(opts) {
  await ensureZstd()

  let socket = opts.socket
  if (!socket) {
    const { host, port } = opts
    if (typeof host !== 'string' || host.length === 0) {
      throw new TypeError('connectRedwire: host required')
    }
    if (typeof port !== 'number' || port <= 0 || port > 0xffff) {
      throw new TypeError('connectRedwire: port required (1-65535)')
    }
    socket = opts.tls
      ? await openTlsSocket(host, port, opts.tls, opts.signal)
      : await openSocket(host, port, opts.signal)
  }

  return await connectRedwireOverSocket(socket, {
    auth: opts.auth,
    clientName: opts.clientName,
    signal: opts.signal,
    readOnly: opts.readOnly === true,
  })
}

async function openSocket(host, port, signal) {
  const { Socket } = await import('node:net')
  return await new Promise((resolve, reject) => {
    const sock = new Socket()
    const abort = () => sock.destroy(new Error('topology connection cancelled'))
    signal?.addEventListener('abort', abort, { once: true })
    const onErr = (err) => {
      sock.removeListener('connect', onOk)
      signal?.removeEventListener('abort', abort)
      reject(err)
    }
    const onOk = () => {
      sock.removeListener('error', onErr)
      signal?.removeEventListener('abort', abort)
      sock.setNoDelay(true)
      resolve(sock)
    }
    sock.once('error', onErr)
    sock.once('connect', onOk)
    if (signal?.aborted) { abort(); return }
    sock.connect(port, host)
  })
}

async function openTlsSocket(host, port, tlsOpts, signal) {
  const tls = await import('node:tls')
  const { isIP } = await import('node:net')
  const name = host.replace(/^\[|\]$/g, '')
  const fs = await import('node:fs/promises')
  const resolveBytes = async (input) => {
    if (input == null) return undefined
    if (typeof input === 'string' && input.includes('-----BEGIN')) return input
    if (typeof input === 'string') return await fs.readFile(input)
    return input // Buffer / Uint8Array
  }
  const ca = await resolveBytes(tlsOpts.ca)
  const cert = await resolveBytes(tlsOpts.cert)
  const key = await resolveBytes(tlsOpts.key)
  return await new Promise((resolve, reject) => {
    const sock = tls.connect({
      host,
      port,
      ca,
      cert,
      key,
      servername: tlsOpts.servername ?? (isIP(name) ? undefined : name),
      rejectUnauthorized: tlsOpts.rejectUnauthorized !== false,
      ALPNProtocols: ['redwire/1'],
      signal,
    })
    const onErr = (err) => {
      sock.removeListener('secureConnect', onOk)
      reject(err)
    }
    const onOk = () => {
      sock.removeListener('error', onErr)
      sock.setNoDelay(true)
      resolve(sock)
    }
    sock.once('error', onErr)
    sock.once('secureConnect', onOk)
  })
}
