/**
 * `red://` connection-string parser.
 *
 * One URL covers every transport RedDB speaks:
 *
 *   red://                                          embedded in-memory
 *   red:///abs/path/data.rdb                        embedded persistent
 *   red://user:pass@host:5050                       remote, default proto=red (wire)
 *   red://host:5000?proto=https                     remote HTTPS
 *   red://host:5432?proto=pg                        PostgreSQL wire
 *   red://host:55055?proto=grpc&token=sk-abc         remote gRPC w/ bearer
 *   red://host:5000?proto=https&apiKey=ak-xyz       remote HTTPS w/ api key
 *
 * Backwards-compat: legacy `memory://`, `file://`, `grpc://` URLs
 * still work via `parseLegacyUrl`. New code should prefer `red://`
 * because it carries auth + protocol selection in one place.
 */

import { RedDBError } from './errors.js'

/**
 * @typedef {object} ParsedUri
 * @property {'embedded' | 'http' | 'https' | 'red' | 'reds' | 'redws' | 'redwss' | 'grpc' | 'grpcs' | 'pg'} kind
 * @property {string} [host]
 * @property {number} [port]
 * @property {string} [path]            // for embedded `file://`-equivalent
 * @property {string} [username]
 * @property {string} [password]
 * @property {string} [token]
 * @property {string} [apiKey]
 * @property {string} [loginUrl]        // explicit override for login flow
 * @property {URLSearchParams} [params] // remaining query params
 * @property {string} originalUri
 */

/**
 * Parse any URI string into a normalised `ParsedUri`.
 * Accepts `red://`, `ws(s)://`, `memory://`, `file://`, `grpc://`
 * (the latter three for backwards compat).
 *
 * An address that asks for TLS gets a TLS kind or is an error: `proto=` with a
 * TLS transport, `tls=true|1`, `sslmode=` except `disable`. TLS always checks
 * the certificate and the host name. `ca`, `cert` and `key` need TLS.
 *
 * @param {string} uri
 * @param {boolean} [tls] Use TLS, whatever the address says.
 * @returns {ParsedUri}
 */
export function parseUri(uri, tls = false) {
  const parsed = parseByScheme(uri)
  if (parsed.kind === 'embedded') return parsed
  const { params } = parsed
  const proto = resolveKind((params.get('proto') ?? '').toLowerCase())
  const asked = [
    asksForTls(params, 'tls', ['true', '1'], ['false', '0']),
    asksForTls(params, 'sslmode', ['require', 'verify-ca', 'verify-full'], ['', 'disable']),
  ]
  if (tls || asked.includes(true) || Object.values(TLS_KIND).includes(proto)) return withTls(parsed)
  const file = ['ca', 'cert', 'key'].find((name) => params.has(name))
  if (file && TLS_KIND[parsed.kind]) {
    throw new RedDBError('INVALID_URI', `${file} needs TLS: use a TLS scheme such as reds://, or tls=true`)
  }
  return parsed
}

const TLS_KIND = { red: 'reds', redws: 'redwss', grpc: 'grpcs', http: 'https' }

/** The same address over TLS. An address that uses TLS already stays as it is. */
function withTls(parsed) {
  const kind = TLS_KIND[parsed.kind]
  if (!kind) return parsed
  const authority = parsed.originalUri.split('://')[1]?.split(/[/?#]/)[0] ?? ''
  const port = /:\d+$/.test(authority) ? parsed.port : defaultPortFor(kind)
  return { ...parsed, kind, port, ...('tls' in parsed ? { tls: true } : {}) }
}

/** True for a value in `yes`, false for one in `no` or none. Anything else is an error. */
function asksForTls(params, name, yes, no) {
  const value = params.get(name)?.toLowerCase()
  if (value === undefined || no.includes(value)) return false
  if (yes.includes(value)) return true
  throw new RedDBError(
    'INVALID_URI',
    `unknown ${name}='${value}'. Supported: ${[...yes, ...no].filter(Boolean).join(' | ')}`,
  )
}

function parseByScheme(uri) {
  if (typeof uri !== 'string' || uri.length === 0) {
    throw new TypeError(
      "connect() requires a URI string (e.g. 'red://localhost:5050' or 'red:///data.rdb')",
    )
  }
  if (uri.startsWith('red+wss://')) {
    return parseRedWebSocketUrl(uri, 'red+wss')
  }
  if (uri.startsWith('red+ws://')) {
    return parseRedWebSocketUrl(uri, 'red+ws')
  }
  if (uri.startsWith('wss://')) {
    return parseRedWebSocketUrl(uri, 'wss')
  }
  if (uri.startsWith('ws://')) {
    return parseRedWebSocketUrl(uri, 'ws')
  }
  if (uri.startsWith('red://') || uri === 'red:' || uri === 'red:/') {
    return parseRedUrl(uri)
  }
  return parseLegacyUrl(uri)
}

/**
 * Parse `ws(s)://[user:pass@]host:port[?token=...]` — RedWire framing
 * tunneled over a binary WebSocket (the browser transport; #937, ADR
 * 0036). Resolves to a `ws(s)://host:port/redwire` endpoint downstream.
 * TLS defaults to port 443; plaintext defaults to port 80.
 */
export function parseRedWssUrl(uri) {
  return parseRedWebSocketUrl(uri, 'red+wss')
}

function parseRedWebSocketUrl(uri, scheme) {
  const tls = scheme === 'red+wss' || scheme === 'wss'
  const prefix = `${scheme}://`
  let parsed
  try {
    // Borrow the URL parser via an `https://` authority so user / pass /
    // host / port / query all decode with the standard rules.
    parsed = new URL('https://' + uri.slice(prefix.length))
  } catch (err) {
    throw new RedDBError('UNPARSEABLE_URI', `failed to parse '${uri}': ${err.message}`)
  }
  if (!parsed.hostname) {
    throw new TypeError(`invalid ${prefix} URI: missing host in '${uri}'`)
  }
  const params = parsed.searchParams
  return {
    kind: tls ? 'redwss' : 'redws',
    path: parsed.pathname !== '/' ? parsed.pathname : undefined,
    host: parsed.hostname,
    port: parsed.port ? Number(parsed.port) : (tls ? 443 : 80),
    tls,
    username: parsed.username ? decodeURIComponent(parsed.username) : undefined,
    password: parsed.password ? decodeURIComponent(parsed.password) : undefined,
    token: params.get('token') ?? undefined,
    apiKey: params.get('apiKey') ?? params.get('api_key') ?? undefined,
    loginUrl: params.get('loginUrl') ?? params.get('login_url') ?? undefined,
    params,
    originalUri: uri,
  }
}

/**
 * Parse a `red://` URL.
 *
 * Authority shape: `[user[:pass]@]host[:port]`
 * Path: optional, used as filesystem path when `host` is absent or
 * is the special token `localhost-embedded` (rare).
 * Query: `proto`, `token`, `apiKey`, `loginUrl`.
 */
export function parseRedUrl(uri) {
  // The host might be missing (`red:///path`), the URL constructor
  // requires *something* there. Re-write to a parse-friendly shape:
  // - `red:///x`     → `red://embedded.local/x`   (embedded with path)
  // - `red://memory` → `red://embedded.local`     (embedded in-memory)
  // - `red://`       → `red://embedded.local`     (embedded in-memory)
  let normalised = uri
  if (uri === 'red:' || uri === 'red:/' || uri === 'red://') {
    normalised = 'red://embedded.local'
  } else if (uri.startsWith('red:///')) {
    normalised = `red://embedded.local${uri.slice('red://'.length)}`
  } else if (
    uri === 'red://memory'
    || uri === 'red://memory/'
    || uri === 'red://:memory'
    || uri === 'red://:memory:'  // SQLite-style ":memory:" alias
  ) {
    normalised = 'red://embedded.local'
  }

  let parsed
  try {
    parsed = new URL(normalised)
  } catch (err) {
    throw new RedDBError('UNPARSEABLE_URI', `failed to parse '${uri}': ${err.message}`)
  }

  const params = parsed.searchParams
  const proto = (params.get('proto') || '').toLowerCase()
  const path = parsed.pathname && parsed.pathname !== '/' ? parsed.pathname : ''

  // Embedded: special host, OR `proto=embedded`, OR no proto + has path
  // and the user clearly meant a file path (red:///abs/path).
  if (parsed.hostname === 'embedded.local') {
    if (path) {
      return {
        kind: 'embedded',
        path,
        params,
        originalUri: uri,
      }
    }
    return {
      kind: 'embedded',
      params,
      originalUri: uri,
    }
  }

  // Remote — default proto is red (wire).
  const kind = resolveKind(proto)
  const port = parsed.port ? Number(parsed.port) : defaultPortFor(kind)
  const username = parsed.username ? decodeURIComponent(parsed.username) : undefined
  const password = parsed.password ? decodeURIComponent(parsed.password) : undefined

  return {
    kind,
    host: parsed.hostname,
    port,
    path: path || undefined,
    username,
    password,
    token: params.get('token') ?? undefined,
    apiKey: params.get('apiKey') ?? params.get('api_key') ?? undefined,
    loginUrl: params.get('loginUrl') ?? params.get('login_url') ?? undefined,
    params,
    originalUri: uri,
  }
}

/**
 * Backwards-compat parser for the legacy URL shapes the driver
 * accepted before `red://` existed. Returns the same `ParsedUri`
 * shape so downstream code is uniform.
 */
export function parseLegacyUrl(uri) {
  if (uri === 'memory://' || uri === 'memory:') {
    return { kind: 'embedded', originalUri: uri }
  }
  if (uri === 'tmp://' || uri === 'tmp:') {
    return { kind: 'embedded', path: 'tmp://', originalUri: uri }
  }
  if (uri.startsWith('file://')) {
    const path = uri.slice('file://'.length)
    if (!path) {
      throw new TypeError(`invalid file:// URI: missing path in '${uri}'`)
    }
    return { kind: 'embedded', path, originalUri: uri }
  }
  if (
    uri.startsWith('grpc://')
    || uri.startsWith('grpcs://')
    || uri.startsWith('reds://')
  ) {
    const scheme = uri.split('://', 1)[0]
    let parsed
    try {
      // Borrow the URL parser via an `https://` authority (same trick as
      // parseRedWssUrl) so userinfo / host / port / query all decode with
      // the standard rules — a naive `hostPort.split(':')` breaks on
      // `reds://user:pass@host:5050` (host becomes `user`, port NaN).
      parsed = new URL('https://' + uri.slice(`${scheme}://`.length))
    } catch (err) {
      throw new RedDBError('UNPARSEABLE_URI', `failed to parse '${uri}': ${err.message}`)
    }
    if (!parsed.hostname) {
      throw new TypeError(`invalid ${scheme}:// URI: missing host in '${uri}'`)
    }
    const legacyKind = scheme === 'reds' ? 'reds' : scheme === 'grpcs' ? 'grpcs' : 'grpc'
    const params = parsed.searchParams
    return {
      kind: legacyKind,
      host: parsed.hostname,
      port: parsed.port ? Number(parsed.port) : defaultPortFor(legacyKind),
      username: parsed.username ? decodeURIComponent(parsed.username) : undefined,
      password: parsed.password ? decodeURIComponent(parsed.password) : undefined,
      token: params.get('token') ?? undefined,
      apiKey: params.get('apiKey') ?? params.get('api_key') ?? undefined,
      loginUrl: params.get('loginUrl') ?? params.get('login_url') ?? undefined,
      params,
      originalUri: uri,
    }
  }
  if (uri.startsWith('http://') || uri.startsWith('https://')) {
    let parsed
    try {
      parsed = new URL(uri)
    } catch (err) {
      throw new RedDBError('UNPARSEABLE_URI', `failed to parse '${uri}': ${err.message}`)
    }
    return {
      kind: parsed.protocol === 'https:' ? 'https' : 'http',
      host: parsed.hostname,
      port: parsed.port ? Number(parsed.port) : defaultPortFor(parsed.protocol === 'https:' ? 'https' : 'http'),
      path: parsed.pathname !== '/' ? parsed.pathname : undefined,
      username: parsed.username ? decodeURIComponent(parsed.username) : undefined,
      password: parsed.password ? decodeURIComponent(parsed.password) : undefined,
      token: parsed.searchParams.get('token') ?? undefined,
      apiKey: parsed.searchParams.get('apiKey') ?? undefined,
      params: parsed.searchParams,
      originalUri: uri,
    }
  }
  throw new RedDBError(
    'UNSUPPORTED_SCHEME',
    `unsupported URI: '${uri}'. Use 'red://...' or one of memory://, file://, grpc://, http(s)://, ws(s)://`,
  )
}

function resolveKind(protoQueryParam) {
  switch (protoQueryParam) {
    case '':
    case 'red':
    case 'redwire':
      return 'red'
    case 'reds':
    case 'redwires':
      return 'reds'
    case 'grpc':
      return 'grpc'
    case 'grpcs':
      return 'grpcs'
    case 'http':
      return 'http'
    case 'https':
      return 'https'
    case 'pg':
    case 'postgres':
    case 'postgresql':
      return 'pg'
    default:
      throw new RedDBError(
        'UNSUPPORTED_PROTO',
        `unknown proto='${protoQueryParam}'. Supported: red | reds | grpc | grpcs | http | https | pg`,
      )
  }
}

function defaultPortFor(kind) {
  switch (kind) {
    case 'http':
      return 5000
    case 'https':
      return 55555
    case 'red':
    case 'reds':
    case 'redwire':
      return 5050
    case 'redws':
      return 80
    case 'redwss':
      return 443
    case 'grpc':
      return 55055
    case 'grpcs':
      return 55555
    case 'pg':
    case 'postgres':
    case 'postgresql':
      return 5432
    default:
      return undefined
  }
}

/**
 * Derive the HTTP login URL (`/auth/login`) from a parsed URI.
 * Used by the auto-login flow when the user supplies `username:password@`
 * but not an explicit `loginUrl`.
 *
 * Strategy: if proto is already http/https, just append `/auth/login`.
 * For grpc/grpcs/pg, default to https://host:443 — operators that
 * don't want that should pass `loginUrl=` explicitly.
 */
export function deriveLoginUrl(parsed) {
  if (parsed.loginUrl) return parsed.loginUrl
  if (!parsed.host) {
    throw new RedDBError(
      'AUTH_LOGIN_NEEDS_HOST',
      'cannot derive loginUrl without a host; pass it explicitly via loginUrl=...',
    )
  }
  if (parsed.kind === 'http' || parsed.kind === 'https') {
    const scheme = parsed.kind
    const port = parsed.port ?? defaultPortFor(parsed.kind)
    return `${scheme}://${parsed.host}:${port}/auth/login`
  }
  // Non-HTTP transports — default to HTTPS on 443 unless the user
  // tells us otherwise.
  return `https://${parsed.host}/auth/login`
}
