import { RedDBError } from './protocol.js'

export class HttpRpcClient {
  constructor({ baseUrl, token }) {
    if (typeof baseUrl !== 'string' || baseUrl.length === 0) {
      throw new TypeError('HttpRpcClient: baseUrl required')
    }
    this.baseUrl = baseUrl.replace(/\/$/, '')
    this.token = token ?? null
  }

  setToken(token) {
    this.token = token
  }

  async close() {
  }

  async call(method, params = {}) {
    const route = ROUTES[method]
    if (!route) {
      throw new RedDBError(
        'UNKNOWN_METHOD',
        `HTTP transport has no route for method '${method}'`,
      )
    }
    const { url, init } = route(this.baseUrl, params)
    const response = await fetch(url, this.attachAuth(init))
    return parseResponse(response)
  }

  attachAuth(init) {
    const headers = new Headers(init.headers || {})
    if (this.token && !headers.has('authorization')) {
      headers.set('authorization', `Bearer ${this.token}`)
    }
    if (init.body && !headers.has('content-type')) {
      headers.set('content-type', 'application/json')
    }
    return { ...init, headers }
  }
}

async function parseResponse(response) {
  const text = await response.text()
  let body = null
  if (text) {
    try {
      body = JSON.parse(text)
    } catch {
      body = { raw: text }
    }
  }
  if (!response.ok) {
    const code = body?.error_code || `HTTP_${response.status}`
    const message = body?.error || body?.message || `request failed with status ${response.status}`
    throw new RedDBError(code, message, body)
  }
  if (body && typeof body === 'object' && 'ok' in body) {
    if (body.ok === false) {
      const code = body.error_code || 'RPC_ERROR'
      throw new RedDBError(code, body.error || 'unknown error', body)
    }
    return body.result ?? body
  }
  return body
}

const ROUTES = {
  health: (base) => ({ url: `${base}/health`, init: { method: 'GET' } }),
  version: (base) => ({ url: `${base}/admin/version`, init: { method: 'GET' } }),
  query: (base, { sql, params }) => ({
    url: `${base}/query`,
    init: {
      method: 'POST',
      body: JSON.stringify(
        Array.isArray(params) ? { query: sql, params } : { query: sql },
      ),
    },
  }),
  insert: (base, { collection, payload }) => ({
    url: `${base}/collections/${encodeURIComponent(collection)}/rows`,
    init: { method: 'POST', body: JSON.stringify(payload) },
  }),
  bulk_insert: (base, { collection, payloads }) => ({
    url: `${base}/collections/${encodeURIComponent(collection)}/bulk/rows`,
    init: { method: 'POST', body: JSON.stringify({ rows: payloads }) },
  }),
  get: (base, { collection, id }) => ({
    url: `${base}/collections/${encodeURIComponent(collection)}/${encodeURIComponent(id)}`,
    init: { method: 'GET' },
  }),
  delete: (base, { collection, id }) => ({
    url: `${base}/collections/${encodeURIComponent(collection)}/${encodeURIComponent(id)}`,
    init: { method: 'DELETE' },
  }),
  'auth.login': (base, { username, password }) => ({
    url: `${base}/auth/login`,
    init: { method: 'POST', body: JSON.stringify({ username, password }) },
  }),
  'auth.whoami': (base) => ({
    url: `${base}/auth/whoami`,
    init: { method: 'GET' },
  }),
  'auth.create_api_key': (base, params = {}) => ({
    url: `${base}/auth/api-keys`,
    init: { method: 'POST', body: JSON.stringify(params) },
  }),
  'auth.revoke_api_key': (base, { key }) => ({
    url: `${base}/auth/api-keys/${encodeURIComponent(key)}`,
    init: { method: 'DELETE' },
  }),
  'auth.change_password': (base, { current_password, new_password }) => ({
    url: `${base}/auth/change-password`,
    init: {
      method: 'POST',
      body: JSON.stringify({
        current_password,
        new_password,
      }),
    },
  }),
  'cache.get': (base, { namespace, key }) => ({
    url: `${base}/cache/ns/${encodeURIComponent(namespace)}/${encodeURIComponent(key)}`,
    init: { method: 'GET' },
  }),
  'cache.put': (base, { namespace, key, value, ttl_ms, tags, policy }) => ({
    url: `${base}/cache/ns/${encodeURIComponent(namespace)}/${encodeURIComponent(key)}`,
    init: { method: 'PUT', body: JSON.stringify({ value, ttl_ms, tags, policy }) },
  }),
  'cache.exists': (base, { namespace, key }) => ({
    url: `${base}/cache/ns/${encodeURIComponent(namespace)}/${encodeURIComponent(key)}/exists`,
    init: { method: 'GET' },
  }),
  'cache.invalidate': (base, { namespace, key }) => ({
    url: `${base}/cache/ns/${encodeURIComponent(namespace)}/${encodeURIComponent(key)}`,
    init: { method: 'DELETE' },
  }),
  'cache.invalidate_prefix': (base, { namespace, prefix }) => ({
    url: `${base}/cache/ns/${encodeURIComponent(namespace)}?prefix=${encodeURIComponent(prefix)}`,
    init: { method: 'DELETE' },
  }),
  'cache.invalidate_tags': (base, { namespace, tags }) => ({
    url: `${base}/cache/ns/${encodeURIComponent(namespace)}/invalidate-tags`,
    init: { method: 'POST', body: JSON.stringify({ tags }) },
  }),
  'cache.flush_namespace': (base, { namespace }) => ({
    url: `${base}/cache/ns/${encodeURIComponent(namespace)}/flush`,
    init: { method: 'POST' },
  }),
}
