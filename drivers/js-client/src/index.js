import {
  RedDBError,
  RedDB as CoreRedDB,
  Collection,
  EmbeddedNotSupported,
  EMBEDDED_REJECTION_MESSAGE,
  isEmbeddedUri,
  rejectEmbeddedUri,
  parseUri,
  deriveLoginUrl,
  login,
  mergeAuthFromUri,
  CREDENTIALS,
  CredentialPool,
  bindCredentials,
  withSessionToken,
} from './core/index.js'
import { HttpRpcClient } from './http.js'
import { GrpcRpcClient } from './grpc.js'
import { connectRedwire } from './redwire.js'
import { connectRedwireWs, REDWIRE_WS_PATH } from './redwire-ws.js'
import { connectRouted } from './core/routing.js'
import { createSelectStream, createInputStream } from './streaming.js'

export { RedDBError, EmbeddedNotSupported, EMBEDDED_REJECTION_MESSAGE, isEmbeddedUri }
export { splitNdjson, RowReadable, RowWritable } from './streaming.js'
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

const NODE_STREAMING = { createSelectStream, createInputStream }

export async function connect(uri, options = {}) {
  return connectRouted(uri, options, connectDirect)
}

async function connectDirect(uri, options = {}, discovery = false) {
  rejectEmbeddedUri(uri)

  const parsed = parseUri(uri, Boolean(options.tls))

  if (parsed.kind === 'embedded') {
    throw new EmbeddedNotSupported(uri)
  }

  const credentials = options[CREDENTIALS] ?? new CredentialPool(mergeAuthFromUri(parsed, options.auth))

  if (parsed.kind === 'redws' || parsed.kind === 'redwss') {
    const scheme = parsed.kind === 'redws' ? 'ws' : 'wss'
    const session = credentials.session(() => `${scheme === 'ws' ? 'http' : 'https'}://${parsed.host}:${parsed.port}/auth/login`)
    return withSessionToken(session, async (token) => {
      const client = await connectRedwireWs({
        url: `${scheme}://${parsed.host}:${parsed.port}${parsed.path ?? REDWIRE_WS_PATH}`,
        auth: token ? { kind: 'bearer', token } : { kind: 'anonymous' },
        WebSocketImpl: options.WebSocketImpl,
        signal: options.signal,
        readOnly: options.readOnly === true,
      })
      return new RedDB(bindCredentials(client, session))
    })
  }

  if (parsed.kind === 'http' || parsed.kind === 'https') {
    const baseUrl = `${parsed.kind}://${parsed.host}:${parsed.port}${parsed.path ?? ''}`
    const session = credentials.session(() => `${baseUrl}/auth/login`)
    return withSessionToken(session, async (token) => {
      const client = bindCredentials(
        new HttpRpcClient({ baseUrl, token, readOnly: options.readOnly === true }),
        session,
      )
      if (!discovery) await client.call('query', { sql: 'SELECT 1', signal: options.signal })
      return new RedDB(client)
    })
  }

  if (parsed.kind === 'grpc' || parsed.kind === 'grpcs') {
    const session = credentials.session(() => deriveLoginUrl(parsed))
    const scheme = parsed.kind === 'grpcs' ? 'https' : 'http'
    return withSessionToken(session, async (token) => {
      const client = await GrpcRpcClient.connect({
        baseUrl: `${scheme}://${parsed.host}:${parsed.port}`,
        token,
        tls: buildTlsOpts(parsed, options.tls),
      })
      return new RedDB(bindCredentials(client, session))
    })
  }

  if (parsed.kind === 'red' || parsed.kind === 'reds') {
    const session = credentials.session(() => deriveLoginUrl(parsed))
    const tls = buildTlsOpts(parsed, options.tls)
    return withSessionToken(session, async (token) => {
      const client = await connectRedwire({
        host: parsed.host,
        port: parsed.port,
        auth: token ? { kind: 'bearer', token } : { kind: 'anonymous' },
        signal: options.signal,
        readOnly: options.readOnly === true,
        ...(tls ? { tls } : {}),
      })
      return new RedDB(bindCredentials(client, session))
    })
  }

  if (parsed.kind === 'pg') {
    throw new RedDBError(
      'PG_TRANSPORT_NOT_WIRED',
      "PostgreSQL wire (proto=pg) requires a node-pg-style client; "
        + "the JS thin client doesn't bundle one. Use a separate `pg` "
        + 'package against the same host:port.',
    )
  }

  throw new RedDBError(
    'UNSUPPORTED_KIND',
    `internal: parsed kind '${parsed.kind}' has no transport`,
  )
}

function buildTlsOpts(parsed, callerTls) {
  if (callerTls && typeof callerTls === 'object') {
    return callerTls
  }
  const params = parsed.params
  if (parsed.kind !== 'reds' && parsed.kind !== 'grpcs') return null
  return {
    ca: params?.get?.('ca') ?? undefined,
    cert: params?.get?.('cert') ?? undefined,
    key: params?.get?.('key') ?? undefined,
    servername: params?.get?.('servername') ?? undefined,
    rejectUnauthorized:
      params?.get?.('rejectUnauthorized') === 'false' ? false : true,
  }
}

export class RedDB extends CoreRedDB {
  constructor(client) {
    super(client, NODE_STREAMING)
  }
}

export { Collection }
