import { RedDBError } from './protocol.js'

const MAX_LSN = (1n << 64n) - 1n
const WATCH_NUMERIC_FIELDS = ['lsn', 'committed_at', 'dropped_event_count']
const WATCH_FIELDS = ['key', 'op', 'before', 'after', ...WATCH_NUMERIC_FIELDS]

export class KvClient {
  constructor(client, collection = 'kv_default') {
    this.client = client
    this.collection = collection
  }

  put(key, value, options = {}) {
    const collection = options.collection ?? this.collection
    const tags = Array.isArray(options.tags) && options.tags.length > 0
      ? ` TAGS [${options.tags.map(kvTagLiteral).join(', ')}]`
      : ''
    const expire = options.expireMs != null ? ` EXPIRE ${Number(options.expireMs)} ms` : ''
    return this.client.call('query', {
      sql: `KV PUT ${kvPath(collection, key)} = ${kvValueLiteral(value)}${expire}${tags}`,
    })
  }

  async incr(key, { collection = this.collection, by = 1, expireMs } = {}) {
    if (!Number.isSafeInteger(by) || by < 1) {
      throw new RedDBError('INVALID_ARGUMENT', 'kv.incr by must be a positive safe integer')
    }
    if (expireMs !== undefined && (!Number.isSafeInteger(expireMs) || expireMs < 0)) {
      throw new RedDBError('INVALID_ARGUMENT', 'kv.incr expireMs must be a non-negative safe integer')
    }
    const expire = expireMs === undefined ? '' : ` EXPIRE ${expireMs} ms`
    const result = await this.client.call('query', {
      sql: `KV INCR ${kvPath(collection, key)} BY ${by}${expire}`,
    })
    const value = result?.rows?.[0]?.value
    // Embedded JSON-RPC can return the exact i64 envelope. Other transports
    // may already have decoded it to bigint.
    if (typeof value?.$int === 'string') return BigInt(value.$int)
    if (typeof value === 'bigint' || Number.isSafeInteger(value)) return value
    throw new RedDBError('INVALID_RESPONSE', 'kv.incr expected an integer counter')
  }

  async get(key, options = {}) {
    const collection = options.collection ?? this.collection
    const result = await this.client.call('query', {
      sql: `KV GET ${kvPath(collection, key)}`,
    })
    return result?.rows?.[0]?.value ?? null
  }

  async getMany(keys, options = {}) {
    const values = []
    for (const key of keys) values.push(await this.get(key, options))
    return values
  }

  async exists(key, options = {}) {
    return { exists: (await this.get(key, options)) !== null }
  }

  async delete(key, options = {}) {
    const collection = options.collection ?? this.collection
    const result = await this.client.call('query', {
      sql: `KV DELETE ${kvPath(collection, key)}`,
    })
    return { affected: result.affected ?? result.affected_rows ?? 0 }
  }

  async list(options = {}) {
    const collection = options.collection ?? this.collection
    const limit = options.limit == null ? 100 : Number(options.limit)
    if (!Number.isInteger(limit) || limit <= 0) {
      throw new RedDBError('INVALID_ARGUMENT', 'kv.list limit must be a positive integer')
    }
    const prefix = options.prefix == null ? '' : String(options.prefix)
    const result = await this.client.call('query', {
      sql: `SELECT key, value FROM ${kvIdentifier(collection)} ORDER BY key ASC LIMIT ${limit}`,
    })
    const rows = result.rows ?? []
    const items = prefix.length > 0
      ? rows.filter((row) => String(row.key).startsWith(prefix))
      : rows
    return { items }
  }

  async invalidateTags(tags, options = {}) {
    const collection = options.collection ?? this.collection
    const result = await this.client.call('query', {
      sql: `INVALIDATE TAGS [${tags.map(kvTagLiteral).join(', ')}] FROM ${kvIdentifier(collection)}`,
    })
    return result.affected ?? result.affected_rows ?? result.rows?.[0]?.invalidated ?? 0
  }

  watch(key, options = {}) {
    const controller = new AbortController()
    const page = this.#watchPage(key, options, controller.signal)
    return {
      [Symbol.asyncIterator]() { return this },
      next: value => page.next(value),
      return(value) {
        controller.abort()
        return page.return(value)
      },
      throw(error) {
        controller.abort()
        return page.throw(error)
      },
    }
  }

  async *#watchPage(key, options, cancel) {
    const closed = this.client.kvWatchSignal
    closed?.throwIfAborted()
    const controller = new AbortController()
    let resolveAbort
    const aborted = new Promise(resolve => { resolveAbort = resolve })
    const onAbort = event => {
      controller.abort(event.target.reason)
      resolveAbort()
    }
    closed?.addEventListener('abort', onAbort, { once: true })
    cancel.addEventListener('abort', onAbort, { once: true })
    let page
    try {
      page = await Promise.race([this.#readWatchPage(key, options, controller.signal), aborted])
    } catch (error) {
      if (!controller.signal.aborted) throw error
    } finally {
      closed?.removeEventListener('abort', onAbort)
      cancel.removeEventListener('abort', onAbort)
    }
    if (cancel.aborted) return
    closed?.throwIfAborted()
    const { text, nextLsn, onCursor } = page
    const blocks = text.split('\n\n')
    for (const [index, block] of blocks.entries()) {
      const lines = block.split('\n').filter(line => line && !line.startsWith(':'))
      if (!lines.length) continue
      const data = lines.filter(line => line.startsWith('data:'))
      if (!data.length) throw new RedDBError('INVALID_RESPONSE', 'kv.watch event is missing data')
      const event = JSON.parse(data.map(line => line.slice(5)).join('\n'))
      if (index === blocks.length - 1) {
        throw new RedDBError('INVALID_RESPONSE', 'kv.watch event ended before its blank line')
      }
      if (!isWatchEvent(event, nextLsn != null)) {
        throw new RedDBError('INVALID_RESPONSE', 'kv.watch expected a KV change event')
      }
      yield event
      if (cancel.aborted) return
      closed?.throwIfAborted()
    }
    if (nextLsn != null) await onCursor(nextLsn)
  }

  async #readWatchPage(key, options, signal) {
    const collection = options.collection ?? this.collection
    const params = new URLSearchParams()
    const { sinceLsn, onCursor } = options
    if (sinceLsn != null) {
      if (typeof sinceLsn === 'bigint'
        ? sinceLsn < 0n || sinceLsn > MAX_LSN
        : !Number.isSafeInteger(sinceLsn) || sinceLsn < 0) {
        throw new RedDBError('INVALID_ARGUMENT', 'kv.watch sinceLsn must be a non-negative safe integer or u64 bigint')
      }
      params.set('since_lsn', String(sinceLsn))
    }
    if (options.limit != null) params.set('limit', String(options.limit))
    const suffix = params.toString() ? `?${params}` : ''
    const path = `/collections/${encodeURIComponent(collection)}/kv/${encodeURIComponent(String(key))}/watch${suffix}`
    const read = async client => {
      if (!client.baseUrl || !client.attachAuth) {
        throw new RedDBError('UNSUPPORTED_TRANSPORT', 'kv.watch requires the HTTP transport')
      }
      const init = client.attachAuth({ method: 'GET', redirect: 'error', cache: 'no-store', signal })
      const response = await fetch(client.baseUrl + path, init)
      signal.throwIfAborted()
      if (response.status !== 200) {
        await response.body?.cancel().catch(() => {})
        const code = response.status === 401 && this.client.kvWatchPage ? 'HTTP_401' : 'HTTP_ERROR'
        throw new RedDBError(code, `kv.watch failed with HTTP ${response.status}`)
      }
      return response
    }
    const response = this.client.kvWatchPage
      ? await this.client.kvWatchPage(read, signal)
      : await read(this.client)
    signal.throwIfAborted()
    const cursor = onCursor ? response.headers.get('X-RedDB-Next-LSN') : null
    let nextLsn
    if (cursor != null) {
      nextLsn = /^\d{1,20}$/.test(cursor) ? BigInt(cursor) : null
      if (nextLsn == null || nextLsn > MAX_LSN || (sinceLsn != null && nextLsn < sinceLsn)) {
        await response.body?.cancel().catch(() => {})
        throw new RedDBError('INVALID_RESPONSE', nextLsn == null
          ? 'kv.watch expected a decimal cursor'
          : 'kv.watch cursor is out of range or moved backwards')
      }
    }
    const text = (await response.text()).replace(/\r\n?/g, '\n')
    return { text, nextLsn, onCursor }
  }

  watchPrefix(prefix, options = {}) {
    return this.watch(`${prefix}.*`, options)
  }
}

function isWatchEvent(event, checkpoint) {
  if (!event || typeof event !== 'object' || Array.isArray(event)) return false
  if (checkpoint && !WATCH_FIELDS.every(name => Object.hasOwn(event, name))) return false
  if ('key' in event || 'op' in event) {
    if (typeof event.key !== 'string' || !['insert', 'update', 'delete'].includes(event.op)) return false
  }
  for (const name of WATCH_NUMERIC_FIELDS) {
    if (!(name in event)) continue
    const value = event[name]
    if (!Number.isInteger(value) || value < 0 || value > Number(MAX_LSN)) return false
  }
  return 'lsn' in event || 'before' in event || 'after' in event
}

function kvPath(collection, key) {
  return `${kvIdentifier(collection)}.${kvKeySegment(key)}`
}

function kvIdentifier(value) {
  const ident = String(value)
  const invalid = ident.match(/[^A-Za-z0-9_]/)
  if (invalid) {
    throw new RedDBError(
      'INVALID_KV_KEY',
      `invalid KV key "${ident}": character "${invalid[0]}" is not supported`,
    )
  }
  return ident
}

function kvKeySegment(value) {
  const key = String(value)
  if (/^[A-Za-z0-9_]+$/.test(key)) return key
  return `'${key.replace(/\\/g, '\\\\').replace(/'/g, "''")}'`
}

function kvValueLiteral(value) {
  if (typeof value === 'number' || typeof value === 'boolean') return String(value)
  if (value == null) return 'NULL'
  if (typeof value === 'object') return `'${JSON.stringify(value).replace(/\\/g, '\\\\').replace(/'/g, "''")}'`
  return `'${String(value).replace(/\\/g, '\\\\').replace(/'/g, "''")}'`
}

function kvTagLiteral(value) {
  return `'${String(value).replace(/\\/g, '\\\\').replace(/'/g, "''")}'`
}
