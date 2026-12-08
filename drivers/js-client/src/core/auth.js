/**
 * Authentication helpers shared across transports.
 *
 *   - `login()`            — username/password → bearer-token exchange over
 *                            the server's `POST /auth/login` HTTP endpoint.
 *   - `mergeAuthFromUri()` — fold credentials parsed from the connection
 *                            URI together with caller-supplied `options.auth`.
 *
 * Uses the global `fetch`; imports zero `node:` built-ins.
 */

import { RedDBError } from './errors.js'

export const LOGIN_RATE_LIMITED = 'AUTH_LOGIN_RATE_LIMITED'
export const DEFAULT_RETRY_AFTER_MS = 5_000
export const MIN_RETRY_AFTER_MS = 1_000
export const MAX_RETRY_AFTER_MS = 300_000

/**
 * Parse an HTTP `Retry-After` value (delta-seconds or HTTP-date) into
 * milliseconds, clamped to [1 s, 300 s]. Returns `null` when absent or
 * unparseable.
 */
export function parseRetryAfter(value, now = Date.now()) {
  if (value == null) return null
  const text = String(value).trim()
  let ms
  if (/^\d+$/.test(text)) ms = Number(text) * 1000
  else if (/[a-z]/i.test(text)) {
    const at = Date.parse(text)
    if (Number.isNaN(at)) return null
    ms = at - now
  } else return null
  return Math.min(MAX_RETRY_AFTER_MS, Math.max(MIN_RETRY_AFTER_MS, ms))
}

/**
 * Exchange username + password for a bearer token via the server's
 * `POST /auth/login` HTTP endpoint. Same flow used by `connect()` when
 * the caller passes `auth: { username, password }`.
 *
 * A `429` answer throws a `RedDBError` with code `AUTH_LOGIN_RATE_LIMITED`,
 * `status: 429` and `retryAfterMs` (from `Retry-After`, clamped to
 * 1 s..300 s, 5 s when absent). Do not log in again before it elapses.
 *
 * @param {string} loginUrl Full URL of the server's auth endpoint.
 * @param {{ username: string, password: string }} credentials
 * @param {{ fetch?: typeof fetch, signal?: AbortSignal, now?: () => number }} [options]
 * The result also carries `serverDateMs`, the server's `Date` response
 * header in Unix milliseconds, when the header is readable.
 *
 * @returns {Promise<{ token: string, username: string, role: string, expires_at: number, serverDateMs?: number }>}
 */
export async function login(loginUrl, { username, password }, { fetch: fetchImpl = globalThis.fetch, signal, now = Date.now } = {}) {
  if (typeof loginUrl !== 'string' || !loginUrl.startsWith('http')) {
    throw new TypeError("login() requires an http(s):// URL pointing at /auth/login")
  }
  if (typeof username !== 'string' || username.length === 0) {
    throw new TypeError('login() requires a non-empty username')
  }
  if (typeof password !== 'string' || password.length === 0) {
    throw new TypeError('login() requires a non-empty password')
  }
  const response = await fetchImpl(loginUrl, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ username, password }),
    signal,
  })
  const body = await response.json().catch(() => ({}))
  if (response.status === 429) {
    const retryAfterMs = parseRetryAfter(response.headers?.get?.('retry-after'), now()) ?? DEFAULT_RETRY_AFTER_MS
    const error = new RedDBError(
      LOGIN_RATE_LIMITED,
      body.error || `auth/login rate limited; retry after ${Math.ceil(retryAfterMs / 1000)}s`,
      body,
    )
    error.status = 429
    error.retryAfterMs = retryAfterMs
    throw error
  }
  if (!response.ok || body.ok === false) {
    const code = body.error_code || `HTTP_${response.status}`
    const message = body.error || `auth/login returned ${response.status}`
    const error = new RedDBError(code, message, body)
    error.status = response.status
    throw error
  }
  if (typeof body.token !== 'string') {
    throw new RedDBError(
      'AUTH_LOGIN_BAD_RESPONSE',
      'auth/login response missing string token',
      body,
    )
  }
  const serverDateMs = Date.parse(response.headers?.get?.('date') ?? '')
  return Number.isFinite(serverDateMs) ? { ...body, serverDateMs } : body
}

/**
 * Fold credentials carried on the parsed URI together with the
 * caller-supplied `options.auth`. `options.auth` wins on every field it
 * sets; URI-derived values are the fallback. Returns a normalised
 * `{ token, username, password, loginUrl }` shape.
 *
 * @param {object} parsed result of `parseUri()`.
 * @param {object} [optionAuth] caller-supplied `options.auth`.
 */
export function mergeAuthFromUri(parsed, optionAuth) {
  const out = {
    token: parsed.token ?? parsed.apiKey ?? null,
    username: parsed.username ?? null,
    password: parsed.password ?? null,
    loginUrl: parsed.loginUrl ?? null,
  }
  if (optionAuth == null) return out
  if (typeof optionAuth !== 'object') {
    throw new TypeError('options.auth must be an object')
  }
  if (optionAuth.token != null) {
    if (typeof optionAuth.token !== 'string' || optionAuth.token.length === 0) {
      throw new TypeError('options.auth.token must be a non-empty string')
    }
    out.token = optionAuth.token
  }
  if (optionAuth.apiKey != null) {
    if (typeof optionAuth.apiKey !== 'string' || optionAuth.apiKey.length === 0) {
      throw new TypeError('options.auth.apiKey must be a non-empty string')
    }
    out.token = optionAuth.apiKey
  }
  if (optionAuth.username != null) {
    if (typeof optionAuth.username !== 'string' || optionAuth.username.length === 0) {
      throw new TypeError('options.auth.username must be a non-empty string')
    }
    out.username = optionAuth.username
  }
  if (optionAuth.password != null) {
    if (typeof optionAuth.password !== 'string' || optionAuth.password.length === 0) {
      throw new TypeError('options.auth.password must be a non-empty string')
    }
    out.password = optionAuth.password
  }
  if (optionAuth.loginUrl != null) {
    out.loginUrl = optionAuth.loginUrl
  }
  return out
}
