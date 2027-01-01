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
export async function connect(uri, options = {}) {
  const parsed = parseUri(uri)
  rejectRemoteUri(parsed)
  if (parsed.kind === 'embedded') {
    const merged = mergeAuthFromUri(parsed, options.auth)
    if (merged.token || merged.username) {
      throw new RedDBError(
        'AUTH_NOT_APPLICABLE',
        'auth is only meaningful for remote connections; embedded modes inherit caller privileges.',
      )
    }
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
export function uriToArgs(uri, auth = null) {
  const parsed = parseUri(uri)
  if (parsed.kind === 'embedded') return embeddedArgs(parsed)
  rejectRemoteUri(parsed)
}
function rejectRemoteUri(parsed) {
  if (parsed.kind === 'embedded') return
  throw new RedDBError('EMBEDDED_ONLY', EMBEDDED_ONLY_MESSAGE)
}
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
  prepare(sql) {
    return this.db.prepare(sql)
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
  transactionSync() {
    throw nestedTransactionError()
  }
}
export class PreparedStatement {
  constructor(db, stmtId, nativeStmt = null, info = null) {
    this.db = db
    this.stmtId = stmtId
    this.nativeStmt = nativeStmt
    this.info = info
    this.rawMode = false
    this.closed = false
    this._packedVer = 0
    this._packedCols = null
    this._packedOne = null
    this._packedMany = null
    const nonSession = Boolean(nativeStmt && info && !info.isSessionScoped)
    this._fastPacked = Boolean(
      nonSession &&
        db.client?.packed &&
        typeof nativeStmt.getSyncPacked1 === 'function' &&
        typeof nativeStmt.allSyncPacked1 === 'function' &&
        typeof nativeStmt.packedColumns === 'function',
    )
    this._fastRun2 = Boolean(nonSession && typeof nativeStmt.runSync2Count === 'function')
    this._fastRun4 = Boolean(nonSession && typeof nativeStmt.runSync4Count === 'function')
  }
  execute(...params) {
    if (this.closed) {
      return Promise.reject(
        new RedDBError('INVALID_ARGUMENT', 'prepared statement is closed'),
      )
    }
    const rawParams = extractRawQueryParams(params)
    if (this.nativeStmt) {
      return this.db.client.executeNativeStatement(
        this.nativeStmt,
        this.info,
        'execute',
        rawParams,
        { inTransaction: this.db.inTransaction },
      )
    }
    return this.db.client.executePrepared(this.stmtId, rawParams, {
      inTransaction: this.db.inTransaction,
    })
  }
  executeSync(...params) {
    if (this.closed) {
      throw new RedDBError('INVALID_ARGUMENT', 'prepared statement is closed')
    }
    const rawParams = extractRawQueryParams(params)
    if (this.nativeStmt) {
      return this.db.client.executeNativeStatementSync(
        this.nativeStmt,
        this.info,
        'executeSync',
        rawParams,
      )
    }
    return this.db.client.executePreparedSync(this.stmtId, rawParams)
  }
  all(...params) {
    if (this.closed) {
      return Promise.reject(
        new RedDBError('INVALID_ARGUMENT', 'prepared statement is closed'),
      )
    }
    const rawParams = extractRawQueryParams(params)
    const raw = this.rawMode
    if (this.nativeStmt) {
      return this.db.client.executeNativeStatement(
        this.nativeStmt,
        this.info,
        'all',
        rawParams,
        { inTransaction: this.db.inTransaction, raw },
      )
    }
    return this.db.client
      .executePrepared(this.stmtId, rawParams, { inTransaction: this.db.inTransaction })
      .then((res) => formatStatementRows(res, raw))
  }
  allSync(p0) {
    if (this.closed) {
      throw new RedDBError('INVALID_ARGUMENT', 'prepared statement is closed')
    }
    if (this._fastPacked && arguments.length === 1 && !Array.isArray(p0)) {
      const client = this.db.client
      if (!client.closed && !client.closing && client.writeTail === null) {
        let text
        try {
          text = this.nativeStmt.allSyncPacked1(p0)
        } catch (err) {
          throw wrapNativeError(err)
        }
        if (text !== null) {
          const packed = client.packed
          if (!this.rawMode) {
            const ver = packed.meta[2]
            if (ver !== this._packedVer) this._refreshPackedSchema(ver)
            if (this._packedMany !== null) {
              const count = packed.meta[0]
              return count === 0
                ? []
                : this._packedMany(packed.tags, packed.nums, packed.strOffs, text, count)
            }
          }
          return unpackPackedRows(packed, text, this._packedCols, this.rawMode)
        }
      }
    }
    return this._allSyncFallback(arguments)
  }
  _allSyncFallback(args) {
    const rawParams =
      args.length === 0
        ? undefined
        : args.length === 1 && Array.isArray(args[0])
          ? args[0]
          : Array.from(args)
    if (this.nativeStmt) {
      return this.db.client.executeNativeStatementSync(
        this.nativeStmt,
        this.info,
        'allSync',
        rawParams,
      )
    }
    return formatStatementRows(
      this.db.client.executePreparedSync(this.stmtId, rawParams),
      this.rawMode,
    )
  }
  _refreshPackedSchema(ver) {
    try {
      this._packedCols = this.nativeStmt.packedColumns()
    } catch (err) {
      throw wrapNativeError(err)
    }
    const compiled = getPackedUnpackers(this._packedCols)
    this._packedOne = compiled ? compiled.one : null
    this._packedMany = compiled ? compiled.many : null
    this._packedVer = ver
  }
  get(...params) {
    if (this.closed) {
      return Promise.reject(
        new RedDBError('INVALID_ARGUMENT', 'prepared statement is closed'),
      )
    }
    const rawParams = extractRawQueryParams(params)
    const raw = this.rawMode
    if (this.nativeStmt) {
      return this.db.client.executeNativeStatement(
        this.nativeStmt,
        this.info,
        'get',
        rawParams,
        { inTransaction: this.db.inTransaction, raw },
      )
    }
    return this.db.client
      .executePrepared(this.stmtId, rawParams, { inTransaction: this.db.inTransaction })
      .then((res) => formatStatementRows(res, raw)[0])
  }
  getSync(p0) {
    if (this.closed) {
      throw new RedDBError('INVALID_ARGUMENT', 'prepared statement is closed')
    }
    if (this._fastPacked && arguments.length === 1 && !Array.isArray(p0)) {
      const client = this.db.client
      if (!client.closed && !client.closing && client.writeTail === null) {
        let text
        try {
          text = this.nativeStmt.getSyncPacked1(p0)
        } catch (err) {
          throw wrapNativeError(err)
        }
        if (text === undefined) return undefined
        if (text !== null) {
          const packed = client.packed
          if (!this.rawMode) {
            const ver = packed.meta[2]
            if (ver !== this._packedVer) this._refreshPackedSchema(ver)
            if (this._packedOne !== null) {
              return this._packedOne(packed.tags, packed.nums, packed.strOffs, text)
            }
          }
          return unpackPackedRow(packed, text, this._packedCols, this.rawMode)
        }
      }
    }
    return this._getSyncFallback(arguments)
  }
  _getSyncFallback(args) {
    const rawParams =
      args.length === 0
        ? undefined
        : args.length === 1 && Array.isArray(args[0])
          ? args[0]
          : Array.from(args)
    if (this.nativeStmt) {
      return this.db.client.executeNativeStatementSync(
        this.nativeStmt,
        this.info,
        'getSync',
        rawParams,
      )
    }
    return formatStatementRows(
      this.db.client.executePreparedSync(this.stmtId, rawParams),
      this.rawMode,
    )[0]
  }
  run(...params) {
    if (this.closed) {
      return Promise.reject(
        new RedDBError('INVALID_ARGUMENT', 'prepared statement is closed'),
      )
    }
    const rawParams = extractRawQueryParams(params)
    if (this.nativeStmt) {
      return this.db.client.executeNativeStatement(
        this.nativeStmt,
        this.info,
        'run',
        rawParams,
        { inTransaction: this.db.inTransaction },
      )
    }
    return this.db.client
      .executePrepared(this.stmtId, rawParams, { inTransaction: this.db.inTransaction })
      .then(formatRunSummary)
  }
  runSync(p0, p1, p2, p3) {
    if (this.closed) {
      throw new RedDBError('INVALID_ARGUMENT', 'prepared statement is closed')
    }
    const argc = arguments.length
    if (argc === 4 && this._fastRun4) {
      const client = this.db.client
      if (!client.closed && !client.closing && client.writeTail === null) {
        let count
        try {
          count = this.nativeStmt.runSync4Count(p0, p1, p2, p3)
        } catch (err) {
          throw wrapNativeError(err)
        }
        return { changes: count, affected: count }
      }
    } else if (argc === 2 && this._fastRun2) {
      const client = this.db.client
      if (!client.closed && !client.closing && client.writeTail === null) {
        let count
        try {
          count = this.nativeStmt.runSync2Count(p0, p1)
        } catch (err) {
          throw wrapNativeError(err)
        }
        return { changes: count, affected: count }
      }
    }
    const rawParams =
      argc === 0
        ? undefined
        : argc === 1 && Array.isArray(p0)
          ? p0
          : Array.from(arguments)
    if (this.nativeStmt) {
      return this.db.client.executeNativeStatementSync(
        this.nativeStmt,
        this.info,
        'runSync',
        rawParams,
      )
    }
    return formatRunSummary(this.db.client.executePreparedSync(this.stmtId, rawParams))
  }
  runManySync(rows) {
    if (this.closed) {
      throw new RedDBError('INVALID_ARGUMENT', 'prepared statement is closed')
    }
    if (typeof this.nativeStmt?.runManySync !== 'function') {
      throw new RedDBError(
        'UNSUPPORTED_TRANSPORT',
        'runManySync() requires a native RedDB addon with batch support',
      )
    }
    return this.db.client.executeNativeStatementSync(
      this.nativeStmt,
      this.info,
      'runManySync',
      rows,
    )
  }
  raw(enabled = true) {
    if (this.closed) {
      throw new RedDBError('INVALID_ARGUMENT', 'prepared statement is closed')
    }
    const next = Boolean(enabled)
    this.rawMode = next
    if (this.nativeStmt) {
      this.db.client.setNativeStatementRaw(this.nativeStmt, next)
    }
    return this
  }
  close() {
    if (this.closed) return false
    this.closed = true
    if (this.nativeStmt) {
      return this.db.client.releaseNativeStatement(this.nativeStmt)
    }
    return this.db.client.releasePrepared(this.stmtId)
  }
}
function formatStatementRows(res, raw) {
  const rows = Array.isArray(res?.rows) ? res.rows : []
  if (!raw) return rows
  const columns = Array.isArray(res?.columns) ? res.columns : []
  return rows.map((row) => columns.map((col) => row[col]))
}
function formatRunSummary(res) {
  const count = typeof res?.affected === 'number' ? res.affected : 0
  return { changes: count, affected: count }
}
function wrapNativeError(err) {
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
const PACKED_UNPACKER_CACHE = new Map()
const PACKED_UNPACKER_CACHE_MAX = 512
let packedCodegenDisabled = false

function getPackedUnpackers(cols) {
  if (packedCodegenDisabled || !Array.isArray(cols) || cols.length === 0 || cols.length > 64) {
    return null
  }
  const key = JSON.stringify(cols)
  const cached = PACKED_UNPACKER_CACHE.get(key)
  if (cached !== undefined) return cached
  const seen = new Set()
  for (let i = 0; i < cols.length; i++) {
    const c = cols[i]
    if (typeof c !== 'string' || c === '__proto__' || seen.has(c)) {
      return null
    }
    seen.add(c)
  }
  const w = cols.length
  const oneFields = new Array(w)
  const manyFields = new Array(w)
  for (let i = 0; i < w; i++) {
    const k = JSON.stringify(cols[i])
    const o0 = i * 2
    const o1 = o0 + 1
    oneFields[i] =
      `${k}:((t=tags[${i}])===3?nums[${i}]:t===4?text.slice(offs[${o0}],offs[${o1}]):t===0?null:t===2)`
    const qi = i === 0 ? 'q' : `q+${i}`
    const mo0 = i === 0 ? 'o' : `o+${o0}`
    const mo1 = `o+${o1}`
    manyFields[i] =
      `${k}:((t=tags[${qi}])===3?nums[${qi}]:t===4?text.slice(offs[${mo0}],offs[${mo1}]):t===0?null:t===2)`
  }
  try {
    const one = new Function(
      'tags',
      'nums',
      'offs',
      'text',
      `let t;return {${oneFields.join(',')}};`,
    )
    const many = new Function(
      'tags',
      'nums',
      'offs',
      'text',
      'count',
      `const out=new Array(count);let t;for(let r=0,q=0,o=0;r<count;r++,q+=${w},o+=${w * 2}){out[r]={${manyFields.join(',')}};}return out;`,
    )
    const entry = { one, many }
    if (PACKED_UNPACKER_CACHE.size >= PACKED_UNPACKER_CACHE_MAX) {
      PACKED_UNPACKER_CACHE.clear()
    }
    PACKED_UNPACKER_CACHE.set(key, entry)
    return entry
  } catch {
    packedCodegenDisabled = true
    return null
  }
}

function setRowProp(obj, col, value) {
  if (col === '__proto__') {
    Object.defineProperty(obj, '__proto__', {
      value,
      enumerable: true,
      writable: true,
      configurable: true,
    })
  } else {
    obj[col] = value
  }
}

function decodePackedCell(tags, nums, offs, text, idx) {
  const t = tags[idx]
  if (t === 3) return nums[idx]
  if (t === 4) {
    const o = idx << 1
    return text.slice(offs[o], offs[o + 1])
  }
  if (t === 0) return null
  return t === 2
}
function unpackPackedRow(packed, text, cols, raw) {
  const w = packed.meta[1]
  const tags = packed.tags
  const nums = packed.nums
  const offs = packed.strOffs
  let t
  if (raw) {
    if (w === 1) {
      return [(t = tags[0]) === 3 ? nums[0] : t === 4 ? text.slice(offs[0], offs[1]) : t === 0 ? null : t === 2]
    }
    if (w === 2) {
      return [
        (t = tags[0]) === 3 ? nums[0] : t === 4 ? text.slice(offs[0], offs[1]) : t === 0 ? null : t === 2,
        (t = tags[1]) === 3 ? nums[1] : t === 4 ? text.slice(offs[2], offs[3]) : t === 0 ? null : t === 2,
      ]
    }
    if (w === 3) {
      return [
        (t = tags[0]) === 3 ? nums[0] : t === 4 ? text.slice(offs[0], offs[1]) : t === 0 ? null : t === 2,
        (t = tags[1]) === 3 ? nums[1] : t === 4 ? text.slice(offs[2], offs[3]) : t === 0 ? null : t === 2,
        (t = tags[2]) === 3 ? nums[2] : t === 4 ? text.slice(offs[4], offs[5]) : t === 0 ? null : t === 2,
      ]
    }
    if (w === 4) {
      return [
        (t = tags[0]) === 3 ? nums[0] : t === 4 ? text.slice(offs[0], offs[1]) : t === 0 ? null : t === 2,
        (t = tags[1]) === 3 ? nums[1] : t === 4 ? text.slice(offs[2], offs[3]) : t === 0 ? null : t === 2,
        (t = tags[2]) === 3 ? nums[2] : t === 4 ? text.slice(offs[4], offs[5]) : t === 0 ? null : t === 2,
        (t = tags[3]) === 3 ? nums[3] : t === 4 ? text.slice(offs[6], offs[7]) : t === 0 ? null : t === 2,
      ]
    }
    const row = new Array(w)
    for (let c = 0; c < w; c++) row[c] = decodePackedCell(tags, nums, offs, text, c)
    return row
  }
  if (w === 1) {
    return { [cols[0]]: decodePackedCell(tags, nums, offs, text, 0) }
  }
  if (w === 2) {
    return {
      [cols[0]]: decodePackedCell(tags, nums, offs, text, 0),
      [cols[1]]: decodePackedCell(tags, nums, offs, text, 1),
    }
  }
  if (w === 3) {
    return {
      [cols[0]]: decodePackedCell(tags, nums, offs, text, 0),
      [cols[1]]: decodePackedCell(tags, nums, offs, text, 1),
      [cols[2]]: decodePackedCell(tags, nums, offs, text, 2),
    }
  }
  if (w === 4) {
    return {
      [cols[0]]: decodePackedCell(tags, nums, offs, text, 0),
      [cols[1]]: decodePackedCell(tags, nums, offs, text, 1),
      [cols[2]]: decodePackedCell(tags, nums, offs, text, 2),
      [cols[3]]: decodePackedCell(tags, nums, offs, text, 3),
    }
  }
  const obj = {}
  for (let c = 0; c < w; c++) setRowProp(obj, cols[c], decodePackedCell(tags, nums, offs, text, c))
  return obj
}
function unpackPackedRows(packed, text, cols, raw) {
  const count = packed.meta[0]
  if (count === 0) return []
  const w = packed.meta[1]
  const tags = packed.tags
  const nums = packed.nums
  const offs = packed.strOffs
  const out = new Array(count)
  if (raw) {
    if (w === 1) {
      for (let r = 0; r < count; r++) out[r] = [decodePackedCell(tags, nums, offs, text, r)]
      return out
    }
    if (w === 2) {
      for (let r = 0, p = 0; r < count; r++, p += 2) {
        out[r] = [
          decodePackedCell(tags, nums, offs, text, p),
          decodePackedCell(tags, nums, offs, text, p + 1),
        ]
      }
      return out
    }
    if (w === 3) {
      for (let r = 0, p = 0; r < count; r++, p += 3) {
        out[r] = [
          decodePackedCell(tags, nums, offs, text, p),
          decodePackedCell(tags, nums, offs, text, p + 1),
          decodePackedCell(tags, nums, offs, text, p + 2),
        ]
      }
      return out
    }
    if (w === 4) {
      for (let r = 0, p = 0; r < count; r++, p += 4) {
        out[r] = [
          decodePackedCell(tags, nums, offs, text, p),
          decodePackedCell(tags, nums, offs, text, p + 1),
          decodePackedCell(tags, nums, offs, text, p + 2),
          decodePackedCell(tags, nums, offs, text, p + 3),
        ]
      }
      return out
    }
    for (let r = 0, base = 0; r < count; r++, base += w) {
      const row = new Array(w)
      for (let c = 0; c < w; c++) row[c] = decodePackedCell(tags, nums, offs, text, base + c)
      out[r] = row
    }
    return out
  }
  if (w === 1) {
    const c0 = cols[0]
    for (let r = 0; r < count; r++) {
      out[r] = { [c0]: decodePackedCell(tags, nums, offs, text, r) }
    }
    return out
  }
  if (w === 2) {
    const c0 = cols[0]
    const c1 = cols[1]
    for (let r = 0, p = 0; r < count; r++, p += 2) {
      out[r] = {
        [c0]: decodePackedCell(tags, nums, offs, text, p),
        [c1]: decodePackedCell(tags, nums, offs, text, p + 1),
      }
    }
    return out
  }
  if (w === 3) {
    const c0 = cols[0]
    const c1 = cols[1]
    const c2 = cols[2]
    for (let r = 0, p = 0; r < count; r++, p += 3) {
      out[r] = {
        [c0]: decodePackedCell(tags, nums, offs, text, p),
        [c1]: decodePackedCell(tags, nums, offs, text, p + 1),
        [c2]: decodePackedCell(tags, nums, offs, text, p + 2),
      }
    }
    return out
  }
  if (w === 4) {
    const c0 = cols[0]
    const c1 = cols[1]
    const c2 = cols[2]
    const c3 = cols[3]
    for (let r = 0, p = 0; r < count; r++, p += 4) {
      out[r] = {
        [c0]: decodePackedCell(tags, nums, offs, text, p),
        [c1]: decodePackedCell(tags, nums, offs, text, p + 1),
        [c2]: decodePackedCell(tags, nums, offs, text, p + 2),
        [c3]: decodePackedCell(tags, nums, offs, text, p + 3),
      }
    }
    return out
  }
  for (let r = 0, base = 0; r < count; r++, base += w) {
    const obj = {}
    for (let c = 0; c < w; c++) {
      setRowProp(obj, cols[c], decodePackedCell(tags, nums, offs, text, base + c))
    }
    out[r] = obj
  }
  return out
}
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
  constructor(client, opts = {}) {
    this.client = client
    this.transport = opts.transport ?? null
    this.helperSpecVersion = HELPER_SPEC_VERSION
    const cacheClient = new CacheClient(client)
    this.cache = callableClient(cacheClient, (namespace) => cacheClient.scope(namespace))
    const queueClient = new QueueClient(client)
    this.queue = callableClient(queueClient, (queue) => queueClient.scope(queue))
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
  query(sql, ...params) {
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
  execute(sql, ...params) {
    return this.query(sql, ...params)
  }
  executeSync(sql, ...params) {
    return this.querySync(sql, ...params)
  }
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
    if (this.client.supportsNativeStatement) {
      const { handle, info } = this.client.prepareStatement(sql)
      return new PreparedStatement(this, null, handle, info)
    }
    const stmtId = this.client.prepare(sql)
    return new PreparedStatement(this, stmtId)
  }
  async insert(collection, payload) {
    const result = await this.client.call('insert', {
      collection,
      payload: serializeJsonValue(payload),
    }).then(normalizeResult)
    return requireInsertId(result, 'insert')
  }
  async bulkInsert(collection, payloads) {
    if (Array.isArray(payloads) && payloads.length === 0) {
      return { affected: 0, rids: [], ids: [] }
    }
    const result = await this.client.call('bulk_insert', {
      collection,
      payloads: serializeJsonValue(payloads),
    }).then(normalizeResult)
    return requireInsertIds(result, payloads.length)
  }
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
  transactionSync(callback) {
    if (this.inTransaction) {
      throw nestedTransactionError()
    }
    if (typeof callback !== 'function') {
      throw new TypeError('transactionSync(callback) requires a function')
    }
    if (!this.client?.supportsDirectQuerySync) {
      throw new RedDBError(
        'UNSUPPORTED_TRANSPORT',
        'transactionSync() requires the in-process native RedDB addon',
      )
    }
    this.inTransaction = true
    let began = false
    try {
      this.querySync('BEGIN')
      began = true
      const result = callback(new TransactionHandle(this))
      if (
        result !== null &&
        (typeof result === 'object' || typeof result === 'function') &&
        typeof result.then === 'function'
      ) {
        throw new TypeError(
          'transactionSync(callback) must be synchronous; use transaction() for async callbacks',
        )
      }
      this.querySync('COMMIT')
      return result
    } catch (err) {
      if (began) {
        try {
          this.querySync('ROLLBACK')
        } catch (rollbackErr) {
          attachRollbackError(err, rollbackErr)
        }
      }
      throw err
    } finally {
      this.inTransaction = false
    }
  }
  exists(collection) {
    return collectionExists(this, collection)
  }
  list() {
    return listCollections(this)
  }
  from(collection) {
    return new TypedQueryBuilder(this, collection)
  }
  get(collection, id) {
    return this.client.call('get', { collection, id: String(id) }).then(normalizeResult)
  }
  delete(collection, id) {
    return this.client.call('delete', { collection, id: String(id) })
  }
  health() {
    return this.client.call('health', {})
  }
  version() {
    return this.client.call('version', {})
  }
  login(username, password) {
    return this.client.call('auth.login', { username, password })
  }
  whoami() {
    return this.client.call('auth.whoami', {})
  }
  changePassword(currentPassword, newPassword) {
    return this.client.call('auth.change_password', {
      current_password: currentPassword,
      new_password: newPassword,
    })
  }
  createApiKey({ username, role } = {}) {
    return this.client.call('auth.create_api_key', { username, role })
  }
  revokeApiKey(key) {
    return this.client.call('auth.revoke_api_key', { key })
  }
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
