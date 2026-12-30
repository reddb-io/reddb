import {
  RedDBError,
  RedDB as CoreRedDB,
  Collection,
  EmbeddedNotSupported,
  EMBEDDED_REJECTION_MESSAGE,
  isEmbeddedUri,
  rejectEmbeddedUri,
  parseUri,
  login,
  mergeAuthFromUri,
  CREDENTIALS,
  CredentialPool,
  bindCredentials,
  withSessionToken,
} from './core/index.js'
import { HttpRpcClient } from './http.js'
import { connectRedwireWs, REDWIRE_WS_PATH } from './redwire-ws.js'
import { createSelectStream, createInputStream } from './streaming-web.js'
import { connectRouted } from './core/routing.js'

export { RedDBError, EmbeddedNotSupported, EMBEDDED_REJECTION_MESSAGE, isEmbeddedUri }
export { RowReadable, RowWritable } from './streaming-web.js'
export { CacheClient, ScopedCacheClient } from './cache.js'
export { KvClient } from './kv.js'
export { QueueClient, ScopedQueueClient, QueueConsumer } from './queue.js'
export { DocumentClient } from './documents.js'
export { ConfigClient } from './config.js'
export { VaultClient } from './vault.js'
export { TypedQueryBuilder } from './db-helpers.js'
export { parseUri, deriveLoginUrl } from './url.js'
export { login }
export {
  blake3,
  HASH_SLOT_COUNT,
  hashShardKeyToSlot,
  hashShardKeyToRangeKey,
  HASH_SLOT_GOLDEN_VECTORS,
} from './core/blake3.js'

const WEB_STREAMING = { createSelectStream, createInputStream }

function browserTransportError(scheme) {
  return new RedDBError(
    'BROWSER_TRANSPORT_UNSUPPORTED',
    `'${scheme}' connections are not available in the browser: the `
      + `browser sandbox exposes no raw TCP socket (red://, reds://, pg) or `
      + `HTTP/2 client (grpc://, grpcs://) to JavaScript. Connect to an `
      + `HTTP(S) endpoint or RedWire WebSocket endpoint instead — e.g. `
      + `'http://host:port' / 'https://host:port' / 'wss://host' — by running `
      + `RedDB's HTTP JSON-RPC listener, its WebSocket edge, or an HTTP gateway `
      + `in front of the server.`,
  )
}

export async function connect(uri, options = {}) {
  return connectRouted(uri, options, connectDirect)
}

async function connectDirect(uri, options = {}, discovery = false) {
  rejectEmbeddedUri(uri)

  const parsed = parseUri(uri, Boolean(options.tls))

  if (parsed.kind === 'embedded') {
    throw new EmbeddedNotSupported(uri)
  }

  if (parsed.kind === 'http' || parsed.kind === 'https') {
    const baseUrl = `${parsed.kind}://${parsed.host}:${parsed.port}${parsed.path ?? ''}`
    const session = credentialsFor(parsed, options).session(() => `${baseUrl}/auth/login`)
    return withSessionToken(session, async (token) => {
      const client = bindCredentials(
        new HttpRpcClient({ baseUrl, token, readOnly: options.readOnly === true }),
        session,
      )
      if (!discovery) await client.call('query', { sql: 'SELECT 1', signal: options.signal })
      return new RedDB(client)
    })
  }

  if (parsed.kind === 'redws' || parsed.kind === 'redwss') {
    const httpScheme = parsed.tls === false ? 'http' : 'https'
    const session = credentialsFor(parsed, options).session(() => `${httpScheme}://${parsed.host}:${parsed.port}/auth/login`)
    const wsScheme = parsed.tls === false ? 'ws' : 'wss'
    const url = `${wsScheme}://${parsed.host}:${parsed.port}${parsed.path ?? REDWIRE_WS_PATH}`
    return withSessionToken(session, async (token) => {
      const auth = token ? { kind: 'bearer', token } : { kind: 'anonymous' }
      const client = await connectRedwireWs({
        url,
        auth,
        signal: options.signal,
        WebSocketImpl: options.WebSocketImpl,
        readOnly: options.readOnly === true,
      })
      return new RedDB(bindCredentials(client, session))
    })
  }

  if (
    parsed.kind === 'grpc'
    || parsed.kind === 'grpcs'
    || parsed.kind === 'red'
    || parsed.kind === 'reds'
    || parsed.kind === 'pg'
  ) {
    throw browserTransportError(parsed.kind)
  }

  throw new RedDBError(
    'UNSUPPORTED_KIND',
    `internal: parsed kind '${parsed.kind}' has no browser transport`,
  )
}

function credentialsFor(parsed, options) {
  return options[CREDENTIALS] ?? new CredentialPool(mergeAuthFromUri(parsed, options.auth))
}

export class RedDB extends CoreRedDB {
  constructor(client) {
    super(client, WEB_STREAMING)
  }
}

export { Collection }
