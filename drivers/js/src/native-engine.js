import { existsSync } from 'node:fs'
import { createRequire } from 'node:module'
import { dirname, join } from 'node:path'

import { RedDBError } from './protocol.js'
import { addonPackageNames, platformPackageNames } from './platform-binary.js'

const require = createRequire(import.meta.url)

const MIN_I64 = -(1n << 63n)
const MAX_I64 = (1n << 63n) - 1n
const MAX_U64 = (1n << 64n) - 1n
const MAX_JSON_PARAM_DEPTH = 128
const CLASSIFY_CACHE_MAX = 512
const CLASSIFY_CACHE_MAX_SQL_LEN = 2048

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

function classifySqlCached(cache, sql) {
  if (sql.length > CLASSIFY_CACHE_MAX_SQL_LEN) {
    return classifySql(sql)
  }
  const hit = cache.get(sql)
  if (hit !== undefined) {
    return hit
  }
  const info = classifySql(sql)
  if (cache.size >= CLASSIFY_CACHE_MAX) {
    const oldest = cache.keys().next().value
    cache.delete(oldest)
  }
  cache.set(sql, info)
  return info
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

export function resolveNativeAddon({
  resolve = (id) => require.resolve(id),
  env = process.env,
  names = [...addonPackageNames(), ...platformPackageNames()],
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

export function openNativeEngine(path, addonPath) {
  const { Engine } = require(addonPath)
  return Engine.open(path)
}

export class NativeRpcClient {
  constructor(engine) {
    this.engine = engine
    this.nextId = 1
    this.closed = false
    this.closing = false
    this.closeReason = null
    this.closePromise = null
    this.writeTail = null
    this.activeReads = new Set()
    this.sqlTxActive = false
    this.rpcTxActive = false
    this.supportsDirectQuery = typeof engine.queryDirect === 'function'
    this.supportsDirectQuerySync = typeof engine.queryDirectSync === 'function'
    this.supportsNativeStatement = typeof engine.prepareStatement === 'function'
    this.supportsPacked = typeof engine.initPackedBuffer === 'function'
    this.packed = null
    this.supportsPrepared =
      this.supportsNativeStatement ||
      (typeof engine.prepare === 'function' &&
        typeof engine.executePrepared === 'function' &&
        typeof engine.executePreparedSync === 'function' &&
        typeof engine.releasePrepared === 'function')
    this.preparedMeta = new Map()
    this.sqlClassifyCache = new Map()
  }

  queryDirect(sql, params, opts = {}) {
    if (this.closed || this.closing) {
      return Promise.reject(this.#closedError())
    }
    const info = classifySqlCached(this.sqlClassifyCache, sql)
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
    this.#assertNoInFlightAsyncWrite('querySync')
    const info = classifySqlCached(this.sqlClassifyCache, sql)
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
    const info = classifySqlCached(this.sqlClassifyCache, sql)
    try {
      const stmtId = this.engine.prepare(sql)
      this.preparedMeta.set(stmtId, info)
      return stmtId
    } catch (err) {
      throw toRedDBError(err)
    }
  }

  prepareStatement(sql) {
    if (this.closed || this.closing) {
      throw this.#closedError()
    }
    if (!this.supportsNativeStatement) {
      throw new RedDBError(
        'UNSUPPORTED_TRANSPORT',
        'prepare() requires the in-process native RedDB addon',
      )
    }
    const info = classifySqlCached(this.sqlClassifyCache, sql)
    try {
      if (this.supportsPacked && this.packed === null) {
        this.packed = this.engine.initPackedBuffer()
      }
      const handle = this.engine.prepareStatement(sql)
      return { handle, info }
    } catch (err) {
      throw toRedDBError(err)
    }
  }

  executeNativeStatement(handle, info, method, params, opts = {}) {
    if (this.closed || this.closing) {
      return Promise.reject(this.#closedError())
    }
    const inTx = Boolean(opts.inTransaction) || this.sqlTxActive || this.rpcTxActive
    const canRunConcurrently = info.isReadOnly && !info.isSessionScoped && !inTx
    const invoke =
      opts.raw !== undefined && (method === 'all' || method === 'get')
        ? () => handle[method](params, opts.raw)
        : () => handle[method](params)

    if (canRunConcurrently) {
      return this.#dispatchConcurrentRead(params, invoke)
    }

    return this.#dispatchBarrierQuery(info, params, invoke)
  }

  executeNativeStatementSync(handle, info, method, params) {
    if (this.closed || this.closing) {
      throw this.#closedError()
    }
    this.#assertNoInFlightAsyncWrite(method)
    try {
      const result = handle[method](params)
      if (info.isSessionScoped) this.#syncTxState()
      return result
    } catch (err) {
      if (info.isSessionScoped) this.#syncTxState()
      throw toRedDBError(err)
    }
  }

  setNativeStatementRaw(handle, enabled) {
    if (this.closed || this.closing) {
      throw this.#closedError()
    }
    try {
      return Boolean(handle.raw(Boolean(enabled)))
    } catch (err) {
      throw toRedDBError(err)
    }
  }

  releaseNativeStatement(handle) {
    if (this.closed || !handle) return false
    try {
      return Boolean(handle.close())
    } catch (err) {
      throw toRedDBError(err)
    }
  }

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
    this.#assertNoInFlightAsyncWrite('executeSync')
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

    const run = this.#enqueueBarrier(() =>
      method === 'version' && typeof this.engine.callSync === 'function'
        ? this.engine.callSync(request)
        : this.engine.call(request),
    )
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

  close() {
    if (this.closed) return Promise.resolve()
    if (this.closePromise) return this.closePromise
    this.closePromise = (async () => {
      try {
        await this.call('close', {})
      } finally {
        this.#shutdown('close requested')
        this.preparedMeta.clear()
        this.sqlClassifyCache.clear()
        this.engine.close()
      }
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

  #assertNoInFlightAsyncWrite(methodName) {
    if (this.writeTail !== null) {
      throw new RedDBError(
        'ASYNC_WRITE_IN_FLIGHT',
        `${methodName}() cannot run while an async write or transaction operation is in flight; await pending writes first`,
      )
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
