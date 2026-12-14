/**
 * Per-connection credential holder.
 *
 * A routed connection opens many transports over its lifetime (endpoints,
 * replicas, independent streams, replacements after I/O errors). Each one
 * needs a bearer token, but a password login is an Argon2 verification on
 * the server — far too expensive to repeat per transport. The holder logs in
 * once, hands the same session token to every transport until it nears
 * expiry, collapses concurrent logins into one request, and refuses to log
 * in again while the server asked us to back off (HTTP 429 `Retry-After`)
 * or after a failed login (exponential backoff with full jitter). A token
 * the server rejects right after issuing it, before accepting it once,
 * gets one immediate re-login;
 * when the replacement is rejected too, further logins back off the same
 * way instead of turning every operation into a login.
 *
 * Caller-supplied tokens / API keys never trigger a login.
 *
 * Imports zero `node:` built-ins.
 */

import { login } from './auth.js'
import { RedDBError } from './errors.js'

export {
  LOGIN_RATE_LIMITED, DEFAULT_RETRY_AFTER_MS, MIN_RETRY_AFTER_MS, MAX_RETRY_AFTER_MS, parseRetryAfter,
} from './auth.js'

const REFRESH_MARGIN_FLOOR_MS = 60_000
const MIN_SESSION_TTL_MS = 60_000
const BACKOFF_BASE_MS = 1_000
const BACKOFF_CAP_MS = 30_000
/** A token rejected younger than this counts as rejected "fresh". */
export const FRESH_TOKEN_WINDOW_MS = 30_000

/** Internal `connectDirect` option carrying the connection's credential pool. */
export const CREDENTIALS = Symbol('reddb.credentials')

const AUTH_FAILURE = new Set(['HTTP_401', 'GRPC_16', 'AUTH_REFUSED', 'UNAUTHENTICATED', 'UNAUTHORIZED'])
/** True when the server rejected the presented credentials. */
export const isAuthFailure = (error) => AUTH_FAILURE.has(error?.code)

/** Exponential backoff with full jitter: uniform in [0, min(cap, base * 2^attempt)). */
export function fullJitterBackoff(attempt, random = Math.random, base = BACKOFF_BASE_MS, cap = BACKOFF_CAP_MS) {
  return Math.floor(random() * Math.min(cap, base * 2 ** attempt))
}

/** A caller-supplied bearer token or API key. Never logs in, never renews. */
export class StaticCredentials {
  constructor(token) { this.value = token }
  get renewable() { return false }
  async token() { return this.value }
  async renew() { return this.value }
  accepted() {}
}

/** Username/password exchanged for a session token, reused until near expiry. */
export class SessionCredentials {
  constructor({ loginUrl, username, password, login: loginFn = login, now = Date.now, random = Math.random }) {
    this.loginUrl = loginUrl
    this.username = username
    this.password = password
    this.loginFn = loginFn
    this.now = now
    this.random = random
    this.current = null
    this.inflight = null
    this.blockedUntil = 0
    this.failures = 0
    this.freshRejections = 0
    this.lastError = null
  }

  get renewable() { return true }

  /** Current session token; logs in (single-flight) only when missing or near expiry. */
  async token() {
    const current = this.current
    const now = this.now()
    if (current && !current.invalid && now < current.refreshAt) {
      // A token that outlived the fresh window was accepted: the server and
      // this client agree again, so the next rejection starts over.
      if (this.freshRejections && now - current.issuedAt >= FRESH_TOKEN_WINDOW_MS) this.freshRejections = 0
      return current.token
    }
    return this.acquire()
  }

  /**
   * The server rejected `stale`. Drop it and log in again — once, shared by
   * every caller reporting the same token. A token that was already replaced
   * returns the replacement without another login.
   */
  /** The server accepted `token`: it is not a fresh rejection candidate. */
  accepted(token) {
    const current = this.current
    if (current?.token !== token || current.accepted) return
    current.accepted = true
    this.freshRejections = 0
  }

  async renew(stale, error = null) {
    const current = this.current
    if (current?.token === stale && !current.invalid) {
      current.invalid = true
      const now = this.now()
      if (!current.accepted && now - current.issuedAt < FRESH_TOKEN_WINDOW_MS) {
        // Rejected right after the login that minted it. The first time,
        // log in again at once; after that, back off before every login.
        this.freshRejections++
        if (this.freshRejections > 1) {
          this.blockedUntil = Math.max(
            this.blockedUntil,
            now + fullJitterBackoff(this.freshRejections - 2, this.random),
          )
          this.lastError = error ?? new RedDBError('AUTH_TOKEN_REJECTED', 'server rejected a freshly issued session token')
        }
      } else {
        this.freshRejections = 0
      }
    }
    return this.token()
  }

  valid(now) {
    const current = this.current
    return current && !current.invalid && now < current.expiresAt ? current.token : null
  }

  acquire() {
    if (this.inflight) return this.inflight
    const now = this.now()
    if (now < this.blockedUntil) {
      const token = this.valid(now)
      return token ? Promise.resolve(token) : Promise.reject(this.lastError)
    }
    this.inflight = this.login().finally(() => { this.inflight = null })
    return this.inflight
  }

  async login() {
    let session
    try {
      session = await this.loginFn(this.loginUrl, { username: this.username, password: this.password })
    } catch (error) {
      const now = this.now()
      const retryAfterMs = error?.retryAfterMs
      this.blockedUntil = now + (Number.isFinite(retryAfterMs)
        ? retryAfterMs + Math.floor(this.random() * retryAfterMs * 0.2)
        : fullJitterBackoff(this.failures, this.random))
      this.failures++
      this.lastError = error
      const token = this.valid(now)
      if (token) return token
      throw error
    }
    const now = this.now()
    let expiresAt = Number(session.expires_at)
    // `expires_at` is Unix milliseconds; without it, reuse until rejected.
    if (!Number.isFinite(expiresAt) || expiresAt <= 0) expiresAt = Infinity
    // Measure the TTL against the server's clock (its `Date` header) when we
    // have it, so a skewed client clock neither shortens nor stretches it.
    const issuedAtServer = Number.isFinite(session.serverDateMs) ? session.serverDateMs : now
    // A skewed clock must not make a fresh token look expired.
    const ttl = Math.max(expiresAt - issuedAtServer, MIN_SESSION_TTL_MS)
    expiresAt = now + ttl
    const refreshAt = ttl === Infinity ? Infinity
      : Math.max(now + ttl / 2, expiresAt - Math.max(REFRESH_MARGIN_FLOOR_MS, ttl * 0.1))
    this.current = { token: session.token, issuedAt: now, expiresAt, refreshAt, invalid: false, accepted: false }
    // Login failures are over. A fresh-token rejection streak is not: it
    // only ends once a token outlives the fresh window, so the next
    // rejection keeps growing the backoff.
    this.failures = 0
    this.blockedUntil = 0
    this.lastError = null
    return session.token
  }
}

/**
 * All credentials of one logical connection. Password sessions are keyed by
 * login URL: by default that URL is derived from each node's own address, so
 * a node is only ever handed a token it minted. An explicit `loginUrl` makes
 * every transport share a single session.
 */
export class CredentialPool {
  constructor(auth = {}, hooks = {}) {
    this.auth = auth
    this.hooks = hooks
    this.static = auth.token ? new StaticCredentials(auth.token) : null
    this.sessions = new Map()
  }

  /** @param {string | (() => string)} loginUrl derived login URL for the target. */
  session(loginUrl) {
    if (this.static) return this.static
    const { username, password } = this.auth
    if (!username || !password) return null
    const url = this.auth.loginUrl ?? (typeof loginUrl === 'function' ? loginUrl() : loginUrl)
    let session = this.sessions.get(url)
    if (!session) {
      session = new SessionCredentials({ ...this.hooks, loginUrl: url, username, password })
      this.sessions.set(url, session)
    }
    return session
  }
}

const bound = new WeakMap()
/** Remember which credentials a transport authenticated with. */
export function bindCredentials(client, credentials) {
  if (credentials && client && typeof client === 'object') bound.set(client, credentials)
  return client
}
export const credentialsOf = (client) => bound.get(client) ?? null

/**
 * Run `open(token)`; on an auth failure renew the token once and retry.
 * Anonymous connections (`credentials == null`) get `token = null`.
 */
export async function withSessionToken(credentials, open) {
  if (!credentials) return open(null)
  const token = await credentials.token()
  let result
  try {
    result = await open(token)
  } catch (error) {
    if (!credentials.renewable || !isAuthFailure(error)) throw error
    const renewed = await credentials.renew(token, error)
    result = await open(renewed)
    credentials.accepted(renewed)
    return result
  }
  credentials.accepted(token)
  return result
}
