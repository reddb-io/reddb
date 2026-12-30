import { RedDBError } from './errors.js'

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

function withTls(parsed) {
  const kind = TLS_KIND[parsed.kind]
  if (!kind) return parsed
  const authority = parsed.originalUri.split('://')[1]?.split(/[/?#]/)[0] ?? ''
  const port = /:\d+$/.test(authority) ? parsed.port : defaultPortFor(kind)
  return { ...parsed, kind, port, ...('tls' in parsed ? { tls: true } : {}) }
}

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

export function parseRedWssUrl(uri) {
  return parseRedWebSocketUrl(uri, 'red+wss')
}

function parseRedWebSocketUrl(uri, scheme) {
  const tls = scheme === 'red+wss' || scheme === 'wss'
  const prefix = `${scheme}://`
  let parsed
  try {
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

export function parseRedUrl(uri) {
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
  return `https://${parsed.host}/auth/login`
}
