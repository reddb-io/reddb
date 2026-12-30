import { RedDBError } from './errors.js'
import { normalizeExactNumbers, normalizeQueryParams, serializeJsonValue } from './serialization.js'
import { requireInsertId, requireInsertIds } from './insert-ids.js'
import { CacheClient } from '../cache.js'
import { KvClient } from '../kv.js'
import { QueueClient } from '../queue.js'
import { DocumentClient } from '../documents.js'
import { ConfigClient } from '../config.js'
import { VaultClient } from '../vault.js'
import { TypedQueryBuilder, collectionExists, listCollections } from '../db-helpers.js'

const NESTED_TX_NOT_SUPPORTED = 'NESTED_TX_NOT_SUPPORTED'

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

class TransactionHandle {
  constructor(db) {
    this.db = db
  }

  query(sql, ...params) {
    return this.db.query(sql, ...params)
  }

  execute(sql, ...params) {
    return this.db.execute(sql, ...params)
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

export class Collection {
  constructor(db, name) {
    if (typeof name !== 'string' || name.length === 0) {
      throw new RedDBError('INVALID_COLLECTION', 'collection(name) requires a non-empty name')
    }
    this.db = db
    this.name = name
  }

  query(sql, ...params) {
    return this.db.query(sql, ...params)
  }

  stream(sql, opts = {}) {
    return this.db.stream(sql, opts)
  }

  inputStream(opts = {}) {
    return this.db.inputStream(this.name, opts)
  }
}

export class RedDB {
  constructor(client, streaming) {
    this.client = client
    this._streaming = streaming ?? null
    const cacheClient = new CacheClient(client)
    this.cache = callableClient(cacheClient, (namespace) => cacheClient.scope(namespace))
    const queueClient = new QueueClient(client)
    this.queue = callableClient(queueClient, (queue) => queueClient.scope(queue))
    this.queues = this.queue
    this.documents = new DocumentClient(this)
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
    const wireParams = normalizeQueryParams(params, this.client.binaryQueryParams === true)
    if (wireParams == null) {
      return this.client.call('query', { sql }).then(normalizeExactNumbers)
    }
    return this.client.call('query', { sql, params: wireParams }).then(normalizeExactNumbers)
  }

  execute(sql, ...params) {
    return this.query(sql, ...params)
  }

  get connectionMode() {
    return this.client?.connectionMode ?? 'read-write'
  }

  get effectiveRoutingMode() {
    return this.client?.effectiveRoutingMode ?? 'direct'
  }

  queryWithOptions(sql, options, ...params) {
    if (typeof this.client.queryWithOptions !== 'function') {
      throw new RedDBError('CONSISTENCY_UNSUPPORTED', 'this transport does not support explicit read consistency')
    }
    const wireParams = normalizeQueryParams(params, this.client.binaryQueryParams === true)
    return this.client.queryWithOptions(sql, options, wireParams).then(normalizeExactNumbers)
  }

  queryForKey(collection, shardKey, sql, ...params) {
    const wireParams = normalizeQueryParams(params, this.client.binaryQueryParams === true)
    if (typeof this.client.queryForKey === 'function') {
      return this.client.queryForKey(collection, shardKey, sql, wireParams).then(normalizeExactNumbers)
    }
    return this.query(sql, ...params)
  }

  async insert(collection, payload) {
    let result = await this.client.call('insert', { collection, payload: serializeJsonValue(payload) })
    result = normalizeExactNumbers(result)
    if (
      result &&
      typeof result === 'object' &&
      !('affected' in result) &&
      ('rid' in result || 'id' in result)
    ) {
      result = { ...result, affected: 1 }
    }
    return requireInsertId(result, 'insert')
  }

  async bulkInsert(collection, payloads) {
    const result = await this.client.call('bulk_insert', {
      collection,
      payloads: serializeJsonValue(payloads),
    }).then(normalizeExactNumbers)
    return requireInsertIds(result, payloads.length)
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

  exists(collection) {
    return collectionExists(this, collection)
  }

  list() {
    return listCollections(this)
  }

  from(collection) {
    return new TypedQueryBuilder(this, collection)
  }

  collection(name) {
    return new Collection(this, name)
  }

  stream(sql, opts = {}) {
    return this.#streaming().createSelectStream(this.client, sql, opts)
  }

  inputStream(target, opts = {}) {
    return this.#streaming().createInputStream(this.client, target, opts)
  }

  #streaming() {
    if (!this._streaming) {
      throw new RedDBError(
        'STREAMING_UNSUPPORTED',
        'this connection was built without a streaming implementation',
      )
    }
    return this._streaming
  }

  get(collection, id) {
    return this.client.call('get', { collection, id: String(id) }).then(normalizeExactNumbers)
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
