import { login } from './auth.js'
import { RedDBError } from './errors.js'

export {
  LOGIN_RATE_LIMITED, DEFAULT_RETRY_AFTER_MS, MIN_RETRY_AFTER_MS, MAX_RETRY_AFTER_MS, parseRetryAfter,
} from './auth.js'

const REFRESH_MARGIN_FLOOR_MS = 60_000
const MIN_SESSION_TTL_MS = 60_000
const BACKOFF_BASE_MS = 1_000
const BACKOFF_CAP_MS = 30_000
export const FRESH_TOKEN_WINDOW_MS = 30_000

export const CREDENTIALS = Symbol('reddb.credentials')

const AUTH_FAILURE = new Set(['HTTP_401', 'GRPC_16', 'AUTH_REFUSED', 'UNAUTHENTICATED', 'UNAUTHORIZED'])
export const isAuthFailure = (error) => AUTH_FAILURE.has(error?.code)

export function fullJitterBackoff(attempt, random = Math.random, base = BACKOFF_BASE_MS, cap = BACKOFF_CAP_MS) {
  return Math.floor(random() * Math.min(cap, base * 2 ** attempt))
}

export class StaticCredentials {
  constructor(token) { this.value = token }
  get renewable() { return false }
  async token() { return this.value }
  async renew() { return this.value }
  accepted() {}
}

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

  async token() {
    const current = this.current
    const now = this.now()
    if (current && !current.invalid && now < current.refreshAt) {
      if (this.freshRejections && now - current.issuedAt >= FRESH_TOKEN_WINDOW_MS) this.freshRejections = 0
      return current.token
    }
    return this.acquire()
  }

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
    if (!Number.isFinite(expiresAt) || expiresAt <= 0) expiresAt = Infinity
    const issuedAtServer = Number.isFinite(session.serverDateMs) ? session.serverDateMs : now
    const ttl = Math.max(expiresAt - issuedAtServer, MIN_SESSION_TTL_MS)
    expiresAt = now + ttl
    const refreshAt = ttl === Infinity ? Infinity
      : Math.max(now + ttl / 2, expiresAt - Math.max(REFRESH_MARGIN_FLOOR_MS, ttl * 0.1))
    this.current = { token: session.token, issuedAt: now, expiresAt, refreshAt, invalid: false, accepted: false }
    this.failures = 0
    this.blockedUntil = 0
    this.lastError = null
    return session.token
  }
}

export class CredentialPool {
  constructor(auth = {}, hooks = {}) {
    this.auth = auth
    this.hooks = hooks
    this.static = auth.token ? new StaticCredentials(auth.token) : null
    this.sessions = new Map()
  }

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
export function bindCredentials(client, credentials) {
  if (credentials && client && typeof client === 'object') bound.set(client, credentials)
  return client
}
export const credentialsOf = (client) => bound.get(client) ?? null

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
