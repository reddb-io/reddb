import { RedDBError } from './protocol.js'

export function parseUri(uri) {
  if (typeof uri !== 'string' || uri.length === 0) {
    throw new TypeError(
      "connect() requires a URI string (e.g. 'red://localhost:5050' or 'red:///data.rdb')",
    )
  }
  if (uri.startsWith('red://') || uri === 'red:' || uri === 'red:/') {
    return parseRedUrl(uri)
  }
  return parseLegacyUrl(uri)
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

export function parseLegacyUrl(uri, platform = globalThis.process?.platform) {
  if (uri === 'memory://' || uri === 'memory:') {
    return { kind: 'embedded', originalUri: uri }
  }
  if (uri === 'tmp://' || uri === 'tmp:') {
    return { kind: 'embedded', path: 'tmp://', originalUri: uri }
  }
  if (uri.startsWith('file://')) {
    let path = uri.slice('file://'.length)
    if (platform === 'win32' && /^\/[A-Za-z]:[\\/]/.test(path)) path = path.slice(1)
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
    `unsupported URI: '${uri}'. Use 'red://...' or one of memory://, tmp://, file://, grpc://, http(s)://`,
  )
}

function resolveKind(protoQueryParam) {
  switch (protoQueryParam) {
    case '':
    case 'red':
      return 'red'
    case 'reds':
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
