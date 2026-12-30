/**
 * In-process embedded engine (the `reddb.node` Node addon).
 *
 * Embedded mode used to spawn `red rpc --stdio` and speak JSON-RPC over the
 * child's pipes. The addon serves both:
 * - the canonical JSON-RPC protocol (`call`, `callSync`) for back-compat and
 *   non-SQL methods (`tx.*`, `cache.*`, `insert`, `bulk_insert`, `version`,
 *   `health`, `ASK`, cursors), and
 * - direct zero-JSON binary N-API query & prepared-statement entry points
 *   (`queryDirect`, `queryDirectSync`, `prepare`, `executePrepared`,
 *   `executePreparedSync`, `releasePrepared`) that run concurrently across
 *   libuv worker threads for non-transactional reads.
 *
 * The addon ships inside the `@reddb-io/red-<platform>` package next to
 * `bin/red` (see `platform-binary.js` for how that package is found).
 * `REDDB_NATIVE_ADDON=/path/to/reddb.node` overrides the lookup.
 */

import { existsSync } from 'node:fs'
import { createRequire } from 'node:module'
import { dirname, join } from 'node:path'

import { RedDBError } from './protocol.js'
import { platformPackageNames } from './platform-binary.js'

const require = createRequire(import.meta.url)

const MIN_I64 = -(1n << 63n)
const MAX_I64 = (1n << 63n) - 1n
const MAX_U64 = (1n << 64n) - 1n
const MAX_JSON_PARAM_DEPTH = 128

const SESSION_SCOPED_KEYWORDS = new Set([
  'BEGIN',
  'START',
  'COMMIT',
  'END',
  'ROLLBACK',
  'ABORT',
  'SAVEPOINT',
  'RELEASE',
  'SET',
  'USE',
  'RESET',
])

const READ_ONLY_KEYWORDS = new Set(['SELECT', 'SHOW', 'DESCRIBE', 'DESC', 'VALUES'])

/**
 * Convert a native N-API error into a `RedDBError`. The Rust addon tags
 * structured errors with `REDDB_ERR:<CODE>:<message>` so error codes survive
 * across both sync throws and async libuv rejections without JSON framing.
 *
 * @param {unknown} err
 * @returns {RedDBError}
 */
export function toRedDBError(err) {
  if (err instanceof RedDBError) return err
  const message = typeof err?.message === 'string' ? err.message : String(err)
  if (message.startsWith('REDDB_ERR:')) {
    const sep = message.indexOf(':', 10)
    if (sep !== -1) {
      return new RedDBError(message.slice(10, sep), message.slice(sep + 1))
    }
  }
  return new RedDBError('QUERY_ERROR', message)
}

/**
 * Classify a SQL string for read/write concurrency scheduling and transaction
 * safety without allocating regexes or parsing an AST.
 *
 * @param {string} sql
 * @returns {{ keyword: string, isAsk: boolean, isSessionScoped: boolean, isReadOnly: boolean }}
 */
export function classifySql(sql) {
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

  const kwStart = i
  while (i < len) {
    const c = sql.charCodeAt(i)
    if ((c >= 65 && c <= 90) || (c >= 97 && c <= 122) || c === 95) {
      i++
    } else {
      break
    }
  }
  const keyword = sql.slice(kwStart, i).toUpperCase()

  // Scan the remainder for a non-trailing `;` outside quotes and comments.
  let seenSemicolon = false
  let hasMultiStatement = false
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
    if (seenSemicolon && c !== 59) {
      hasMultiStatement = true
      break
    }
    if (c === 39) {
      i++
      while (i < len) {
        if (sql.charCodeAt(i) === 39) {
          if (i + 1 < len && sql.charCodeAt(i + 1) === 39) {
            i += 2
            continue
          }
          i++
          break
        }
        i++
      }
      continue
    }
    if (c === 34) {
      i++
      while (i < len) {
        if (sql.charCodeAt(i) === 34) {
          if (i + 1 < len && sql.charCodeAt(i + 1) === 34) {
            i += 2
            continue
          }
          i++
          break
        }
        i++
      }
      continue
    }
    if (c === 59) {
      seenSemicolon = true
    }
    i++
  }

  const isAsk = !hasMultiStatement && keyword === 'ASK'
  const isSessionScoped = hasMultiStatement || SESSION_SCOPED_KEYWORDS.has(keyword)
  const isReadOnly =
    !hasMultiStatement &&
    (READ_ONLY_KEYWORDS.has(keyword) ||
      (keyword === 'EXPLAIN' && !/\bANALYZE\b/i.test(sql)))

  return { keyword, isAsk, isSessionScoped, isReadOnly }
}

function validateDirectParams(params) {
  if (params == null) return
  if (!Array.isArray(params)) {
    throw new RedDBError('INVALID_PARAMS', "'params' must be an array")
  }
  for (let i = 0; i < params.length; i++) {
    validateSingleDirectParam(params[i])
  }
}

function validateSingleDirectParam(value) {
  if (value == null) return
  const t = typeof value
  if (t === 'boolean' || t === 'number' || t === 'string') return
  if (t === 'bigint') {
    if ((value >= MIN_I64 && value <= MAX_I64) || (value >= 0n && value <= MAX_U64)) return
    throw new RedDBError('UNSUPPORTED_PARAM', 'integer value is outside i64/u64 range')
  }
  if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) {
      throw new RedDBError('UNSUPPORTED_PARAM', 'cannot encode invalid Date query parameter')
    }
    return
  }
  if (
    value instanceof Uint8Array ||
    value instanceof Float32Array ||
    value instanceof Float64Array ||
    (typeof Buffer !== 'undefined' && value instanceof Buffer)
  ) {
    return
  }
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) {
      if (typeof value[i] !== 'number') {
        throw new RedDBError('UNSUPPORTED_PARAM', 'array query parameters must contain only numbers')
      }
    }
    return
  }
  if (t === 'object' && Object.getPrototypeOf(value) === Object.prototype) {
    validateJsonTree(value, 0)
    return
  }
  throw new RedDBError('UNSUPPORTED_PARAM', `cannot encode query parameter of type ${t}`)
}

function validateJsonTree(value, depth) {
  if (depth >= MAX_JSON_PARAM_DEPTH) {
    throw new RedDBError(
      'INVALID_PARAMS',
      `JSON parameter exceeds maximum nesting depth of ${MAX_JSON_PARAM_DEPTH}`,
    )
  }
  if (value == null) return
  const t = typeof value
  if (t === 'boolean' || t === 'number' || t === 'string') return
  if (t === 'bigint') {
    if ((value >= MIN_I64 && value <= MAX_I64) || (value >= 0n && value <= MAX_U64)) return
    throw new RedDBError('UNSUPPORTED_PARAM', 'integer value is outside i64/u64 range')
  }
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) {
      validateJsonTree(value[i], depth + 1)
    }
    return
  }
  if (t === 'object') {
    if ('$number' in value || '$decimalText' in value) {
      throw new RedDBError('UNSUPPORTED_EXACT_NUMBER', 'superseded exact-number envelope')
    }
    for (const item of Object.values(value)) {
      if (item === undefined || typeof item === 'symbol' || typeof item === 'function') continue
      validateJsonTree(item, depth + 1)
    }
    return
  }
  throw new RedDBError('UNSUPPORTED_PARAM', `cannot encode JSON parameter property of type ${t}`)
}

/**
 * @returns {string | null} path to `reddb.node`, or null when no addon is
 *   installed for this host.
 */
export function resolveNativeAddon({
  resolve = (id) => require.resolve(id),
  env = process.env,
  names = platformPackageNames(),
} = {}) {
  const override = env.REDDB_NATIVE_ADDON
  if (typeof override === 'string' && override !== '') return override
  for (const name of names) {
    let manifest
    try {
      manifest = resolve(`${name}/package.json`)
    } catch {
      continue
    }
    const addon = join(dirname(manifest), 'reddb.node')
    if (existsSync(addon)) return addon
  }
  return null
}

/**
 * Open an embedded engine through the addon.
 * @param {string | undefined} path database file, or undefined for in-memory
 * @param {string} addonPath
 */
export function openNativeEngine(path, addonPath) {
  const { Engine } = require(addonPath)
  return Engine.open(path)
}

/**
 * In-process client over the native RedDB addon. Implements the `RpcClient`
 * surface (`call`, `close`) plus direct binary N-API query & prepared-statement
 * methods (`queryDirect`, `queryDirectSync`, `prepare`, `executePrepared`,
 * `executePreparedSync`, `releasePrepared`).
 *
 * Concurrency and ordering model (RW-barrier):
 * - Non-transactional read-only `queryDirect` / `executePrepared` calls run
 *   concurrently across libuv worker threads with zero promise chaining when
 *   no write/barrier is in flight (`Promise.all([...])` scales across cores).
 * - Multiple reads issued after an un-awaited write wait for that write to
 *   complete, then fan out in parallel together.
 * - Writes, session-scoped statements (`BEGIN`/`COMMIT`/`ROLLBACK`/etc.),
 *   transactional queries, and legacy JSON-RPC `call()` requests drain active
 *   reads and serialize strictly in call order so transaction isolation,
 *   un-awaited write ordering, and `close()` teardown remain deterministic.
 */
export class NativeRpcClient {
  /**
   * @param {{
   *   call(request: string): Promise<string>,
   *   callSync?(request: string): string,
   *   queryDirect?(sql: string, params?: unknown[]): Promise<unknown>,
   *   queryDirectSync?(sql: string, params?: unknown[]): unknown,
   *   prepare?(sql: string): number,
   *   executePrepared?(stmtId: number, params?: unknown[]): Promise<unknown>,
   *   executePreparedSync?(stmtId: number, params?: unknown[]): unknown,
   *   releasePrepared?(stmtId: number): boolean,
   *   inTransaction?(): boolean,
   *   close(): void,
   * }} engine
   */
  constructor(engine) {
    this.engine = engine
    this.nextId = 1
    this.closed = false
    this.closing = false
    this.closeReason = null
    /** @type {Promise<void> | null} */
    this.closePromise = null
    /** @type {Promise<void> | null} */
    this.writeTail = null
    /** @type {Set<Promise<void>>} */
    this.activeReads = new Set()
    this.sqlTxActive = false
    this.rpcTxActive = false
    this.supportsDirectQuery = typeof engine.queryDirect === 'function'
    this.supportsDirectQuerySync = typeof engine.queryDirectSync === 'function'
    this.supportsPrepared =
      typeof engine.prepare === 'function' &&
      typeof engine.executePrepared === 'function' &&
      typeof engine.executePreparedSync === 'function' &&
      typeof engine.releasePrepared === 'function'
    /** @type {Map<number, { keyword: string, isAsk: boolean, isSessionScoped: boolean, isReadOnly: boolean }>} */
    this.preparedMeta = new Map()
  }

  /**
   * Execute a SQL query directly via binary N-API (zero JSON framing).
   *
   * @param {string} sql
   * @param {unknown[] | undefined} params
   * @param {{ inTransaction?: boolean }} [opts]
   */
  queryDirect(sql, params, opts = {}) {
    if (this.closed || this.closing) {
      return Promise.reject(this.#closedError())
    }
    const info = classifySql(sql)
    const inTx = Boolean(opts.inTransaction) || this.sqlTxActive || this.rpcTxActive
    const canRunConcurrently = info.isReadOnly && !info.isSessionScoped && !inTx

    if (canRunConcurrently) {
      return this.#dispatchConcurrentRead(
        params,
        () => this.engine.queryDirect(sql, params),
      )
    }

    return this.#dispatchBarrierQuery(
      info,
      params,
      () => this.engine.queryDirect(sql, params),
    )
  }

  /**
   * Synchronous in-process direct query (zero thread-hop, zero Promise).
   *
   * @param {string} sql
   * @param {unknown[] | undefined} params
   */
  queryDirectSync(sql, params) {
    if (this.closed || this.closing) {
      throw this.#closedError()
    }
    if (!this.supportsDirectQuerySync) {
      throw new RedDBError(
        'UNSUPPORTED_TRANSPORT',
        'querySync() requires the in-process native RedDB addon',
      )
    }
    const info = classifySql(sql)
    if (info.isAsk && typeof this.engine.callSync === 'function') {
      const id = this.nextId++
      const request = JSON.stringify({ jsonrpc: '2.0', id, method: 'query', params: { sql } })
      const envelope = JSON.parse(this.engine.callSync(request))
      if (envelope.error) {
        throw new RedDBError(
          envelope.error.code ?? 'UNKNOWN',
          envelope.error.message ?? 'unknown error',
          envelope.error.data,
        )
      }
      return envelope.result
    }
    try {
      const result = this.engine.queryDirectSync(sql, params)
      if (info.isSessionScoped) this.#syncTxState()
      return result
    } catch (err) {
      if (info.isSessionScoped) this.#syncTxState()
      throw toRedDBError(err)
    }
  }

  /**
   * Prepare a SQL statement once and return its native statement handle ID.
   *
   * @param {string} sql
   * @returns {number}
   */
  prepare(sql) {
    if (this.closed || this.closing) {
      throw this.#closedError()
    }
    if (!this.supportsPrepared) {
      throw new RedDBError(
        'UNSUPPORTED_TRANSPORT',
        'prepare() requires the in-process native RedDB addon',
      )
    }
    const info = classifySql(sql)
    try {
      const stmtId = this.engine.prepare(sql)
      this.preparedMeta.set(stmtId, info)
      return stmtId
    } catch (err) {
      throw toRedDBError(err)
    }
  }

  /**
   * Execute a prepared statement asynchronously via binary N-API.
   *
   * @param {number} stmtId
   * @param {unknown[] | undefined} params
   * @param {{ inTransaction?: boolean }} [opts]
   */
  executePrepared(stmtId, params, opts = {}) {
    if (this.closed || this.closing) {
      return Promise.reject(this.#closedError())
    }
    const info = this.preparedMeta.get(stmtId) ?? {
      keyword: '',
      isAsk: false,
      isSessionScoped: false,
      isReadOnly: false,
    }
    const inTx = Boolean(opts.inTransaction) || this.sqlTxActive || this.rpcTxActive
    const canRunConcurrently = info.isReadOnly && !info.isSessionScoped && !inTx

    if (canRunConcurrently) {
      return this.#dispatchConcurrentRead(
        params,
        () => this.engine.executePrepared(stmtId, params),
      )
    }

    return this.#dispatchBarrierQuery(
      info,
      params,
      () => this.engine.executePrepared(stmtId, params),
    )
  }

  /**
   * Execute a prepared statement synchronously in-process.
   *
   * @param {number} stmtId
   * @param {unknown[] | undefined} params
   */
  executePreparedSync(stmtId, params) {
    if (this.closed || this.closing) {
      throw this.#closedError()
    }
    if (!this.supportsPrepared) {
      throw new RedDBError(
        'UNSUPPORTED_TRANSPORT',
        'executePreparedSync() requires the in-process native RedDB addon',
      )
    }
    const info = this.preparedMeta.get(stmtId)
    try {
      const result = this.engine.executePreparedSync(stmtId, params)
      if (info?.isSessionScoped) this.#syncTxState()
      return result
    } catch (err) {
      if (info?.isSessionScoped) this.#syncTxState()
      throw toRedDBError(err)
    }
  }

  /**
   * Release a prepared statement handle.
   *
   * @param {number} stmtId
   * @returns {boolean}
   */
  releasePrepared(stmtId) {
    this.preparedMeta.delete(stmtId)
    if (this.closed || !this.supportsPrepared) return false
    try {
      return Boolean(this.engine.releasePrepared(stmtId))
    } catch (err) {
      throw toRedDBError(err)
    }
  }

  call(method, params = {}) {
    if (this.closed || this.closing) {
      return Promise.reject(this.#closedError())
    }
    const id = this.nextId++
    const request = JSON.stringify({ jsonrpc: '2.0', id, method, params })
    if (method === 'tx.begin') {
      this.rpcTxActive = true
    }
    if (method === 'close') {
      this.closing = true
    }

    const run = this.#enqueueBarrier(() => this.engine.call(request))
    return run.then(
      (line) => {
        const envelope = JSON.parse(line)
        if (method === 'close') this.#shutdown('close requested')
        if (envelope.error) {
          if (method === 'tx.begin') this.rpcTxActive = false
          this.#syncTxState()
          throw new RedDBError(
            envelope.error.code ?? 'UNKNOWN',
            envelope.error.message ?? 'unknown error',
            envelope.error.data,
          )
        }
        if (method === 'tx.commit' || method === 'tx.rollback') {
          this.rpcTxActive = false
        }
        this.#syncTxState()
        return envelope.result
      },
      (err) => {
        if (method === 'tx.begin') this.rpcTxActive = false
        this.#syncTxState()
        throw toRedDBError(err)
      },
    )
  }

  /** Send `close` (draining active reads/writes and discarding any open tx), then release the file lock. */
  close() {
    if (this.closed) return Promise.resolve()
    if (this.closePromise) return this.closePromise
    this.closePromise = (async () => {
      try {
        await this.call('close', {})
      } catch {
        // best effort — the engine may already be shut down
      }
      this.#shutdown('close requested')
      this.preparedMeta.clear()
      this.engine.close()
    })()
    return this.closePromise
  }

  #dispatchConcurrentRead(params, invokeNative) {
    if (this.writeTail === null) {
      let promise
      try {
        promise = invokeNative()
      } catch (err) {
        throw toRedDBError(err)
      }
      const wrapped = promise.catch((err) => {
        throw toRedDBError(err)
      })
      return this.#trackRead(wrapped)
    }

    // Validate synchronously so invalid params throw immediately at call site
    // even while queued behind a pending write.
    validateDirectParams(params)
    const waitFor = this.writeTail
    const wrapped = waitFor
      .then(() => {
        if (this.closed) throw this.#closedError()
        return invokeNative()
      })
      .catch((err) => {
        throw toRedDBError(err)
      })
    return this.#trackRead(wrapped)
  }

  #dispatchBarrierQuery(info, params, invokeNative) {
    validateDirectParams(params)
    const opensTx =
      info.isSessionScoped && (info.keyword === 'BEGIN' || info.keyword === 'START')
    if (opensTx) {
      this.sqlTxActive = true
    }

    const run = this.#enqueueBarrier(() => {
      if (this.closed) {
        return Promise.reject(this.#closedError())
      }
      let promise
      try {
        promise = invokeNative()
      } catch (err) {
        return Promise.reject(toRedDBError(err))
      }
      return promise
    })

    return run.then(
      (result) => {
        if (info.isSessionScoped) this.#syncTxState()
        return result
      },
      (err) => {
        if (info.isSessionScoped) this.#syncTxState()
        throw toRedDBError(err)
      },
    )
  }

  #enqueueBarrier(startFn) {
    const prevWrite = this.writeTail
    const pendingReads = this.activeReads.size > 0 ? Array.from(this.activeReads) : null

    let run
    if (prevWrite === null && pendingReads === null) {
      run = Promise.resolve().then(startFn)
    } else if (prevWrite !== null && pendingReads === null) {
      run = prevWrite.then(startFn)
    } else if (prevWrite === null) {
      run = Promise.all(pendingReads).then(startFn)
    } else {
      run = Promise.all([prevWrite, ...pendingReads]).then(startFn)
    }

    let tail
    tail = run.then(
      () => {
        if (this.writeTail === tail) this.writeTail = null
      },
      () => {
        if (this.writeTail === tail) this.writeTail = null
      },
    )
    this.writeTail = tail
    return run
  }

  #trackRead(promise) {
    let tracked
    tracked = promise.then(
      () => {
        this.activeReads.delete(tracked)
      },
      () => {
        this.activeReads.delete(tracked)
      },
    )
    this.activeReads.add(tracked)
    return promise
  }

  #syncTxState() {
    if (typeof this.engine.inTransaction === 'function') {
      try {
        this.sqlTxActive = Boolean(this.engine.inTransaction())
      } catch {
        this.sqlTxActive = false
      }
    }
  }

  #closedError() {
    return new RedDBError('CLIENT_CLOSED', `client is closed: ${this.closeReason ?? 'unknown'}`)
  }

  #shutdown(reason) {
    if (this.closed) return
    this.closed = true
    this.closeReason = reason
    this.sqlTxActive = false
    this.rpcTxActive = false
  }
}
