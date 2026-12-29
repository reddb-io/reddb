/**
 * RedDB JavaScript driver.
 *
 * Public API:
 *   import { connect } from '@reddb-io/sdk'
 *   const db = await connect('file:///data.rdb')
 *   const result = await db.query('SELECT * FROM users LIMIT 10')
 *   const inserted = await db.insert('users', { name: 'Alice' })
 *   await db.bulkInsert('users', [{ name: 'Bob' }, { name: 'Carol' }])
 *   const row = await db.get('users', '42')
 *   await db.delete('users', '42')
 *   await db.close()
 *
 * Connection URIs:
 *   - 'memory://'                — ephemeral in-memory database (embedded)
 *   - 'file:///absolute/path'    — embedded, persisted to disk
 *
 * Remote URIs belong to @reddb-io/client. This SDK is embedded-only.
 */

import { RpcClient, RedDBError } from './protocol.js'
import { parseUri } from './url.js'
import { CacheClient } from './cache.js'
import { KvClient } from './kv.js'
import { QueueClient } from './queue.js'
import { DocumentClient } from './documents.js'
import { TimeSeriesClient } from './timeseries.js'
import { ConfigClient } from './config.js'
import { VaultClient } from './vault.js'
import { TypedQueryBuilder, collectionExists, listCollections } from './db-helpers.js'

export { RedDBError }
export { CacheClient, ScopedCacheClient } from './cache.js'
export { KvClient } from './kv.js'
export { QueueClient, ScopedQueueClient, QueueConsumer } from './queue.js'
export { DocumentClient } from './documents.js'
export { TimeSeriesClient } from './timeseries.js'
export { ConfigClient } from './config.js'
export { VaultClient } from './vault.js'
export { TypedQueryBuilder } from './db-helpers.js'
export { parseUri, deriveLoginUrl } from './url.js'

export const EMBEDDED_ONLY_MESSAGE =
  'remote URIs are not supported in @reddb-io/sdk; install @reddb-io/client for grpc/http/red transports'

/**
 * SDK Helper Spec version this driver implements. See
 * `docs/legacy/spec/sdk-helpers.md` §14 — every official driver exposes this so
 * cross-driver CI dashboards can assert against it.
 */
export const HELPER_SPEC_VERSION = '1.0'

const MIN_INSERT_ID_ENGINE_VERSION = '1.0.9'
const NESTED_TX_NOT_SUPPORTED = 'NESTED_TX_NOT_SUPPORTED'
const MIN_I64 = -(1n << 63n)
const MAX_I64 = (1n << 63n) - 1n
const MAX_U64 = (1n << 64n) - 1n

function callableClient(instance, createScope) {
  const callable = (...args) => createScope(...args)
  Object.defineProperty(callable, '__reddbClientInstance', { value: instance })
  Object.assign(callable, instance)
  for (const name of Object.getOwnPropertyNames(Object.getPrototypeOf(instance))) {
    if (name === 'constructor' || typeof instance[name] !== 'function') continue
    callable[name] = instance[name].bind(instance)
  }
  return callable
}

/**
 * Connect to a RedDB instance.
 *
 * @param {string} uri Connection URI. See module docstring for accepted schemes.
 * @param {object} [options]
 * @param {string} [options.binary] Override the path to the `red` binary.
 * @param {object} [options.auth] Authentication credentials. See module docstring.
 * @param {string} [options.auth.token] Bearer / API-key token.
 * @param {string} [options.auth.apiKey] Alias for `token`.
 * @param {string} [options.auth.username] Username for password login.
 * @param {string} [options.auth.password] Password for password login.
 * @returns {Promise<RedDB>}
 */
export async function connect(uri, options = {}) {
  const parsed = parseUri(uri)
  rejectRemoteUri(parsed)

  // Embedded modes: spawn the binary with stdio JSON-RPC. Auth is
  // not applicable (caller already has filesystem privileges).
  if (parsed.kind === 'embedded') {
    const merged = mergeAuthFromUri(parsed, options.auth)
    if (merged.token || merged.username) {
      throw new RedDBError(
        'AUTH_NOT_APPLICABLE',
        'auth is only meaningful for remote connections; embedded modes inherit caller privileges.',
      )
    }
    // In-process addon when one is installed for this host (and the caller
    // did not ask for a specific binary); otherwise the `red rpc --stdio`
    // subprocess. Both serve the same JSON-RPC protocol.
    const { NativeRpcClient, openNativeEngine, resolveNativeAddon } = await import('./native-engine.js')
    const addon = options.binary ? null : resolveNativeAddon()
    if (addon) {
      const client = new NativeRpcClient(openNativeEngine(parsed.path || undefined, addon))
      await client.call('version', {})
      return new RedDB(client, { transport: 'embedded' })
    }
    const { resolveSdkBinary } = await import('./binary.js')
    const { spawnRed } = await import('./spawn.js')
    const args = embeddedArgs(parsed)
    const binary = options.binary ?? resolveSdkBinary()
    const child = await spawnRed(binary, args)
    const client = new RpcClient(child)
    await client.call('version', {})
    return new RedDB(client, { transport: 'embedded' })
  }
}

// Coerce a JS query parameter to a JSON-serializable shape the server
// understands. Values JSON cannot represent losslessly use the
// stdio/HTTP query parameter envelopes.
function serializeParam(value) {
  assertSupportedParam(value)
  if (typeof value === 'bigint') {
    return exactIntegerEnvelope(value)
  }
  if (value instanceof Float32Array || value instanceof Float64Array) {
    return Array.from(value)
  }
  if (value instanceof Date) {
    return { $ts: String(BigInt(value.getTime()) * 1_000_000n) }
  }
  if (value instanceof Uint8Array || (typeof Buffer !== 'undefined' && value instanceof Buffer)) {
    return { $bytes: bytesToBase64(value) }
  }
  if (typeof value === 'number' && !Number.isFinite(value)) {
    if (Number.isNaN(value)) return { $float: 'NaN' }
    return { $float: value > 0 ? 'Infinity' : '-Infinity' }
  }
  if (typeof value === 'string' && isUuidString(value)) {
    return { $uuid: value }
  }
  return value
}

function serializeJsonValue(value) {
  if (typeof value === 'bigint') {
    return exactIntegerEnvelope(value)
  }
  if (Array.isArray(value)) {
    return value.map(serializeJsonValue)
  }
  if (value && typeof value === 'object' && Object.getPrototypeOf(value) === Object.prototype) {
    if ('$number' in value || '$decimalText' in value) {
      throw new RedDBError('UNSUPPORTED_EXACT_NUMBER', 'superseded exact-number envelope')
    }
    const out = {}
    for (const [key, item] of Object.entries(value)) out[key] = serializeJsonValue(item)
    return out
  }
  return value
}

function exactIntegerEnvelope(value) {
  if (value >= MIN_I64 && value <= MAX_I64) {
    return { $int: value.toString() }
  }
  if (value >= 0n && value <= MAX_U64) {
    return { $uint: value.toString() }
  }
  throw new RedDBError('UNSUPPORTED_PARAM', 'integer value is outside i64/u64 range')
}

function assertSupportedParam(value) {
  if (value == null) return
  if (
    typeof value === 'boolean'
    || typeof value === 'bigint'
    || typeof value === 'number'
    || typeof value === 'string'
  ) {
    return
  }
  if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) {
      throw new RedDBError('UNSUPPORTED_PARAM', 'cannot encode invalid Date query parameter')
    }
    return
  }
  if (
    value instanceof Uint8Array
    || value instanceof Float32Array
    || value instanceof Float64Array
    || (typeof Buffer !== 'undefined' && value instanceof Buffer)
  ) {
    return
  }
  if (Array.isArray(value)) {
    if (value.every((item) => typeof item === 'number')) return
    throw new RedDBError(
      'UNSUPPORTED_PARAM',
      'array query parameters must contain only numbers',
    )
  }
  if (typeof value === 'object' && Object.getPrototypeOf(value) === Object.prototype) {
    return
  }
  throw new RedDBError(
    'UNSUPPORTED_PARAM',
    `cannot encode query parameter of type ${typeof value}`,
  )
}

function normalizeQueryParams(args) {
  if (args.length === 0) return null
  if (args.length === 1 && Array.isArray(args[0])) return args[0].map(serializeParam)
  return args.map(serializeParam)
}

function extractRawQueryParams(args) {
  if (args.length === 0) return undefined
  if (args.length === 1 && Array.isArray(args[0])) return args[0]
  return args
}

function isAskSql(sql) {
  const len = sql.length
  let i = 0
  while (i < len) {
    const c = sql.charCodeAt(i)
    if (c === 32 || c === 9 || c === 10 || c === 13 || c === 12) {
      i++
      continue
    }
    if (c === 45 && i + 1 < len && sql.charCodeAt(i + 1) === 45) {
      i += 2
      while (i < len && sql.charCodeAt(i) !== 10) i++
      continue
    }
    if (c === 47 && i + 1 < len && sql.charCodeAt(i + 1) === 42) {
      i += 2
      while (i + 1 < len && !(sql.charCodeAt(i) === 42 && sql.charCodeAt(i + 1) === 47)) i++
      i = Math.min(i + 2, len)
      continue
    }
    break
  }
  if (i + 3 > len) return false
  const head = sql.slice(i, i + 3).toUpperCase()
  if (head !== 'ASK') return false
  if (i + 3 === len) return true
  const next = sql.charCodeAt(i + 3)
  return !((next >= 65 && next <= 90) || (next >= 97 && next <= 122) || (next >= 48 && next <= 57) || next === 95)
}

function bytesToBase64(value) {
  const bytes = value instanceof Uint8Array
    ? value
    : new Uint8Array(value.buffer, value.byteOffset, value.byteLength)
  if (typeof Buffer !== 'undefined') {
    return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString('base64')
  }
  let text = ''
  for (const byte of bytes) text += String.fromCharCode(byte)
  // eslint-disable-next-line no-undef
  return btoa(text)
}

function base64ToBytes(value) {
  if (typeof Buffer !== 'undefined') {
    const buf = Buffer.from(value, 'base64')
    return new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength)
  }
  // eslint-disable-next-line no-undef
  const text = atob(value)
  const out = new Uint8Array(text.length)
  for (let i = 0; i < text.length; i++) out[i] = text.charCodeAt(i)
  return out
}

function isUuidString(value) {
  return /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(value)
}

function normalizeResult(value) {
  if (Array.isArray(value)) return value.map(normalizeResult)
  if (value && typeof value === 'object') {
    const keys = Object.keys(value)
    if (keys.length === 1) {
      if (typeof value.$bytes === 'string') return base64ToBytes(value.$bytes)
      if (typeof value.$uuid === 'string') return value.$uuid
      if (typeof value.$float === 'string') {
        if (value.$float === 'NaN') return Number.NaN
        if (value.$float === 'Infinity' || value.$float === '+Infinity') return Infinity
        if (value.$float === '-Infinity') return -Infinity
      }
      if (typeof value.$int === 'string' || typeof value.$uint === 'string') {
        return BigInt(value.$int ?? value.$uint)
      }
      if (typeof value.$decimal === 'string') return value.$decimal
      if ('$number' in value || '$decimalText' in value) {
        throw new RedDBError('UNSUPPORTED_EXACT_NUMBER', 'superseded exact-number envelope')
      }
      if (typeof value.$ts === 'string' || typeof value.$ts === 'number') {
        const raw = typeof value.$ts === 'string'
          ? BigInt(value.$ts)
          : BigInt(Math.trunc(value.$ts))
        return new Date(Number(raw / 1_000_000n))
      }
    }
    const out = {}
    for (const [key, item] of Object.entries(value)) out[key] = normalizeResult(item)
    return out
  }
  return value
}

function embeddedArgs(parsed) {
  if (parsed.path === 'tmp://') return ['rpc', '--stdio', '--temporary']
  if (parsed.path) return ['rpc', '--stdio', '--path', parsed.path]
  return ['rpc', '--stdio', '--memory']
}

/**
 * Merge `options.auth` (legacy `{ token, apiKey, username, password }`
 * shape) with credentials lifted from the URI itself. Explicit
 * `options.auth` always wins to keep behaviour predictable.
 */
function mergeAuthFromUri(parsed, optionAuth) {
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

/**
 * Backwards-compatible shim: translate a URI into argv for
 * `red rpc --stdio`. New code should call `parseUri` directly and
 * route via `connect`. Kept exported for tests that pre-date the
 * `red://` parser.
 */
export function uriToArgs(uri, auth = null) {
  const parsed = parseUri(uri)
  if (parsed.kind === 'embedded') return embeddedArgs(parsed)
  rejectRemoteUri(parsed)
}

function rejectRemoteUri(parsed) {
  if (parsed.kind === 'embedded') return
  throw new RedDBError('EMBEDDED_ONLY', EMBEDDED_ONLY_MESSAGE)
}


/**
 * Connection handle. Methods map 1:1 to JSON-RPC methods on the binary.
 */
class TransactionHandle {
  constructor(db) {
    this.db = db
  }

  query(sql, ...params) {
    return this.db.query(sql, ...params)
  }

  querySync(sql, ...params) {
    return this.db.querySync(sql, ...params)
  }

  execute(sql, ...params) {
    return this.db.execute(sql, ...params)
  }

  executeSync(sql, ...params) {
    return this.db.executeSync(sql, ...params)
  }

  insert(collection, payload) {
    return this.db.insert(collection, payload)
  }

  bulkInsert(collection, payloads) {
    return this.db.bulkInsert(collection, payloads)
  }

  async transaction() {
    throw nestedTransactionError()
  }
}

/**
 * Reusable prepared-statement handle backed by the native in-process addon.
 * Returned by `db.prepare(sql)`.
 */
export class PreparedStatement {
  constructor(db, stmtId) {
    this.db = db
    this.stmtId = stmtId
    this.closed = false
  }

  execute(...params) {
    if (this.closed) {
      return Promise.reject(
        new RedDBError('INVALID_ARGUMENT', 'prepared statement is closed'),
      )
    }
    const rawParams = extractRawQueryParams(params)
    return this.db.client.executePrepared(this.stmtId, rawParams, {
      inTransaction: this.db.inTransaction,
    })
  }

  executeSync(...params) {
    if (this.closed) {
      throw new RedDBError('INVALID_ARGUMENT', 'prepared statement is closed')
    }
    const rawParams = extractRawQueryParams(params)
    return this.db.client.executePreparedSync(this.stmtId, rawParams)
  }

  close() {
    if (this.closed) return false
    this.closed = true
    return this.db.client.releasePrepared(this.stmtId)
  }
}

/**
 * Spec §7 transaction client. Returned by `db.tx()`. Exposes the imperative
 * `begin` / `commit` / `rollback` trio (each resolves to a `QueryResult`) plus
 * the optional `run(callback)` form. Transaction state is tracked on the parent
 * `RedDB` so it serialises with `db.transaction()` and nested opens are
 * rejected rather than silently interleaved.
 */
export class TxClient {
  constructor(db) {
    this.db = db
    this.active = false
  }

  async begin() {
    if (this.db.inTransaction) {
      throw nestedTransactionError()
    }
    this.db.inTransaction = true
    this.active = true
    try {
      return await this.db.query('BEGIN')
    } catch (err) {
      this.db.inTransaction = false
      this.active = false
      throw err
    }
  }

  async commit() {
    if (!this.active) {
      throw new RedDBError('INVALID_ARGUMENT', 'tx.commit() called without an open transaction')
    }
    try {
      return await this.db.query('COMMIT')
    } finally {
      this.active = false
      this.db.inTransaction = false
    }
  }

  async rollback() {
    if (!this.active) {
      throw new RedDBError('INVALID_ARGUMENT', 'tx.rollback() called without an open transaction')
    }
    try {
      return await this.db.query('ROLLBACK')
    } finally {
      this.active = false
      this.db.inTransaction = false
    }
  }

  /**
   * Callback form: commit on success, roll back and re-throw on failure.
   * Nested `tx.run` rejects with `INVALID_ARGUMENT` — callers wanting
   * savepoints issue them directly via `tx.query()` (spec §7.2; the README
   * records this choice).
   */
  async run(callback) {
    if (typeof callback !== 'function') {
      throw new TypeError('tx.run(callback) requires a function')
    }
    if (this.db.inTransaction) {
      throw new RedDBError(
        'INVALID_ARGUMENT',
        'nested tx.run() is not supported; issue savepoints via tx.query() instead',
      )
    }
    await this.begin()
    try {
      const result = await callback(new TransactionHandle(this.db))
      await this.commit()
      return result
    } catch (err) {
      if (this.active) {
        try {
          await this.rollback()
        } catch (rollbackErr) {
          attachRollbackError(err, rollbackErr)
        }
      }
      throw err
    }
  }
}

export class RedDB {
  /**
   * @param {RpcClient} client
   * @param {object} [opts]
   * @param {string} [opts.transport] Underlying transport label
   *   (normally 'embedded'). Used to gate calls that the embedded
   *   stdio bridge does not serve, like `cache.*`.
   */
  constructor(client, opts = {}) {
    this.client = client
    this.transport = opts.transport ?? null
    this.helperSpecVersion = HELPER_SPEC_VERSION
    const cacheClient = new CacheClient(client)
    this.cache = callableClient(cacheClient, (namespace) => cacheClient.scope(namespace))
    const queueClient = new QueueClient(client)
    this.queue = callableClient(queueClient, (queue) => queueClient.scope(queue))
    // Spec §6: the canonical namespace is the plural `queues`. `queue` is kept
    // as a back-compat alias to the same handle.
    this.queues = this.queue
    this.documents = new DocumentClient(this)
    this.timeseries = new TimeSeriesClient(this)
    const defaultKv = new KvClient(client)
    this.kv = Object.assign((collection) => {
      if (typeof collection !== 'string' || collection.length === 0) {
        throw new TypeError('kv(collection) requires a non-empty collection')
      }
      return new KvClient(client, collection)
    }, {
      put: defaultKv.put.bind(defaultKv),
      incr: defaultKv.incr.bind(defaultKv),
      invalidateTags: defaultKv.invalidateTags.bind(defaultKv),
      watch: defaultKv.watch.bind(defaultKv),
      watchPrefix: defaultKv.watchPrefix.bind(defaultKv),
    })
    this.config = (collection = 'red.config') => new ConfigClient(client, collection)
    this.vault = (collection = 'red.vault') => new VaultClient(client, collection)
    this.secrets = (collection) => {
      if (typeof collection !== 'string' || collection.length === 0) {
        throw new TypeError('secrets(collection) requires a non-empty collection')
      }
      return new VaultClient(client, collection)
    }
    this.inTransaction = false
  }

  /**
   * Execute a SQL query.
   *
   * Two signatures:
   *   - `query(sql)` — legacy single-arg form.
   *   - `query(sql, ...params)` — positional `$N` bind values.
   *   - `query(sql, paramsArray)` — legacy array form.
   *
   * Returns `{ statement, affected, columns, rows }`.
   */
  query(sql, ...params) {
    // Spec §3.1 / §2.5: empty SQL is a caller bug; reject locally before
    // touching the wire.
    if (typeof sql !== 'string' || sql.trim().length === 0) {
      return Promise.reject(
        new RedDBError('INVALID_ARGUMENT', 'query() requires a non-empty SQL string'),
      )
    }
    if (this.client?.supportsDirectQuery && !isAskSql(sql)) {
      const rawParams = extractRawQueryParams(params)
      return this.client.queryDirect(sql, rawParams, { inTransaction: this.inTransaction })
    }
    const wireParams = normalizeQueryParams(params)
    if (wireParams == null) {
      return this.client.call('query', { sql }).then(normalizeResult)
    }
    return this.client.call('query', { sql, params: wireParams }).then(normalizeResult)
  }

  /**
   * Execute a SQL query synchronously in-process via the native addon
   * (zero thread-pool hop, zero Promise allocation).
   *
   * Returns `{ statement, affected, columns, rows }`.
   */
  querySync(sql, ...params) {
    if (typeof sql !== 'string' || sql.trim().length === 0) {
      throw new RedDBError('INVALID_ARGUMENT', 'querySync() requires a non-empty SQL string')
    }
    if (!this.client?.supportsDirectQuerySync) {
      throw new RedDBError(
        'UNSUPPORTED_TRANSPORT',
        'querySync() requires the in-process native RedDB addon',
      )
    }
    const rawParams = extractRawQueryParams(params)
    return this.client.queryDirectSync(sql, rawParams)
  }

  /** Execute a SQL statement. Alias for `query`, including parameter binding. */
  execute(sql, ...params) {
    return this.query(sql, ...params)
  }

  /** Synchronous alias for `querySync`. */
  executeSync(sql, ...params) {
    return this.querySync(sql, ...params)
  }

  /**
   * Prepare a SQL statement once for repeated direct binary execution via
   * `stmt.execute(...)` or `stmt.executeSync(...)`.
   */
  prepare(sql) {
    if (typeof sql !== 'string' || sql.trim().length === 0) {
      throw new RedDBError('INVALID_ARGUMENT', 'prepare() requires a non-empty SQL string')
    }
    if (!this.client?.supportsPrepared) {
      throw new RedDBError(
        'UNSUPPORTED_TRANSPORT',
        'prepare() requires the in-process native RedDB addon',
      )
    }
    const stmtId = this.client.prepare(sql)
    return new PreparedStatement(this, stmtId)
  }

  /** Insert one row. Returns `{ affected, rid, id }`; `id` is a legacy alias. */
  async insert(collection, payload) {
    const result = await this.client.call('insert', {
      collection,
      payload: serializeJsonValue(payload),
    }).then(normalizeResult)
    return requireInsertId(result, 'insert')
  }

  /** Insert many rows in one call. Returns `{ affected, rids, ids }`; `ids` is a legacy alias. */
  async bulkInsert(collection, payloads) {
    // Spec §3.4: empty payloads is a no-op returning `{ affected: 0, rids: [] }`.
    if (Array.isArray(payloads) && payloads.length === 0) {
      return { affected: 0, rids: [], ids: [] }
    }
    const result = await this.client.call('bulk_insert', {
      collection,
      payloads: serializeJsonValue(payloads),
    }).then(normalizeResult)
    return requireInsertIds(result, payloads.length)
  }

  /**
   * Spec §7 transaction handle. `db.tx()` returns a {@link TxClient} exposing
   * imperative `begin` / `commit` / `rollback` plus a `run(callback)` form.
   * `db.transaction(callback)` remains as the original callback-only shortcut.
   */
  tx() {
    return new TxClient(this)
  }

  async transaction(callback) {
    if (this.inTransaction) {
      throw nestedTransactionError()
    }
    if (typeof callback !== 'function') {
      throw new TypeError('transaction(callback) requires a function')
    }

    this.inTransaction = true
    let began = false
    try {
      await this.query('BEGIN')
      began = true
      const result = await callback(new TransactionHandle(this))
      await this.query('COMMIT')
      return result
    } catch (err) {
      if (began) {
        try {
          await this.query('ROLLBACK')
        } catch (rollbackErr) {
          attachRollbackError(err, rollbackErr)
        }
      }
      throw err
    } finally {
      this.inTransaction = false
    }
  }

  /** Return true when a collection is visible in the catalog. */
  exists(collection) {
    return collectionExists(this, collection)
  }

  /** List visible collections using SHOW COLLECTIONS. */
  list() {
    return listCollections(this)
  }

  /** Return a caller-typed query builder for a collection. */
  from(collection) {
    return new TypedQueryBuilder(this, collection)
  }

  /** Get an entity by id. Returns `{ entity }` (entity is `null` if not found). */
  get(collection, id) {
    return this.client.call('get', { collection, id: String(id) }).then(normalizeResult)
  }

  /** Delete an entity by id. Returns `{ affected }`. */
  delete(collection, id) {
    return this.client.call('delete', { collection, id: String(id) })
  }

  /** Probe the server. Returns `{ ok: true, version }`. */
  health() {
    return this.client.call('health', {})
  }

  /** Server version + protocol version. */
  version() {
    return this.client.call('version', {})
  }

  // ---------------------------------------------------------------
  // Auth surface — these are not available in embedded mode because the
  // bridge layer doesn't expose `auth.*` JSON-RPC methods locally.
  // Use @reddb-io/client for remote authenticated servers.
  // ---------------------------------------------------------------

  /**
   * Exchange username + password for a bearer token when the underlying
   * client supports auth RPCs. Embedded SDK connections do not.
   */
  login(username, password) {
    return this.client.call('auth.login', { username, password })
  }

  /** Identify the current caller. Returns `{ username, role }`. */
  whoami() {
    return this.client.call('auth.whoami', {})
  }

  /** Change the current caller's password. */
  changePassword(currentPassword, newPassword) {
    return this.client.call('auth.change_password', {
      current_password: currentPassword,
      new_password: newPassword,
    })
  }

  /**
   * Mint a long-lived API key for the caller (or a sub-user, when
   * the caller has `Admin` role). Returns `{ key, role, created_at }`.
   * Pass the returned `key` back via `auth: { apiKey: key }` on
   * future `connect()` calls.
   */
  createApiKey({ username, role } = {}) {
    return this.client.call('auth.create_api_key', { username, role })
  }

  /** Revoke an API key by its public id. */
  revokeApiKey(key) {
    return this.client.call('auth.revoke_api_key', { key })
  }

  /** Close the connection and wait for the binary to exit. */
  close() {
    return this.client.close()
  }
}

function nestedTransactionError() {
  return new RedDBError(
    NESTED_TX_NOT_SUPPORTED,
    `${NESTED_TX_NOT_SUPPORTED}: nested transactions are not supported on one connection`,
  )
}

function attachRollbackError(err, rollbackErr) {
  if (err && typeof err === 'object') {
    try {
      err.rollbackError = rollbackErr
    } catch {
      // Preserve the original callback/query error even for frozen errors.
    }
  }
}

function requireInsertId(result, method) {
  if (!result || typeof result !== 'object' || (result.rid == null && result.id == null)) {
    throw new RedDBError(
      'ENGINE_TOO_OLD',
      `${method}() requires RedDB engine >= ${MIN_INSERT_ID_ENGINE_VERSION} with insert id support`,
    )
  }
  if (result.rid == null) result.rid = result.id
  if (result.id == null) result.id = result.rid
  return result
}

function requireInsertIds(result, expected) {
  if (
    !result ||
    typeof result !== 'object' ||
    (!Array.isArray(result.rids) && !Array.isArray(result.ids))
  ) {
    throw new RedDBError(
      'ENGINE_TOO_OLD',
      `bulkInsert() requires RedDB engine >= ${MIN_INSERT_ID_ENGINE_VERSION} with bulk insert id support`,
    )
  }
  if (!Array.isArray(result.rids)) result.rids = result.ids
  if (!Array.isArray(result.ids)) result.ids = result.rids
  if (result.rids.length !== expected) {
    throw new RedDBError(
      'INVALID_RESPONSE',
      `bulkInsert() expected ${expected} rids, got ${result.rids.length}`,
    )
  }
  return result
}
