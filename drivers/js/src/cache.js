export class CacheClient {
  static [Symbol.hasInstance](value) {
    const candidate = value?.__reddbClientInstance ?? value
    return this.prototype.isPrototypeOf(candidate)
  }

  constructor(client) {
    this._client = client
  }

  scope(namespace) {
    if (typeof namespace !== 'string' || namespace.length === 0) {
      throw new TypeError('cache(namespace) requires a non-empty namespace')
    }
    return new ScopedCacheClient(this, namespace)
  }

  async get(namespace, key) {
    const result = await this._client.call('cache.get', { namespace, key })
    if (result == null || result.value == null) return null
    return base64ToBytes(result.value)
  }

  async put(namespace, key, value, opts = {}) {
    const encoded = bytesToBase64(value)
    await this._client.call('cache.put', {
      namespace,
      key,
      value: encoded,
      ...opts,
    })
  }

  async exists(namespace, key) {
    const result = await this._client.call('cache.exists', { namespace, key })
    return result?.status ?? 'maybe'
  }

  async invalidate(namespace, key) {
    await this._client.call('cache.invalidate', { namespace, key })
  }

  async invalidatePrefix(namespace, prefix) {
    const result = await this._client.call('cache.invalidate_prefix', { namespace, prefix })
    return result?.removed ?? 0
  }

  async invalidateTags(namespace, tags) {
    const result = await this._client.call('cache.invalidate_tags', { namespace, tags })
    return result?.removed ?? 0
  }

  async flushNamespace(namespace) {
    await this._client.call('cache.flush_namespace', { namespace })
  }
}

export class ScopedCacheClient {
  constructor(cacheClient, namespace) {
    this.cacheClient = cacheClient
    this.namespace = namespace
  }
  get(key) { return this.cacheClient.get(this.namespace, key) }
  put(key, value, options = {}) { return this.cacheClient.put(this.namespace, key, value, options) }
  exists(key) { return this.cacheClient.exists(this.namespace, key) }
  invalidate(key) { return this.cacheClient.invalidate(this.namespace, key) }
  invalidatePrefix(prefix) { return this.cacheClient.invalidatePrefix(this.namespace, prefix) }
  invalidateTags(tags) { return this.cacheClient.invalidateTags(this.namespace, tags) }
  flush() { return this.cacheClient.flushNamespace(this.namespace) }
}

function bytesToBase64(value) {
  if (typeof value === 'string') {
    const bytes = new TextEncoder().encode(value)
    return bufToBase64(bytes)
  }
  if (value instanceof Uint8Array || (typeof Buffer !== 'undefined' && Buffer.isBuffer(value))) {
    return bufToBase64(value)
  }
  throw new TypeError('cache value must be a string, Uint8Array, or Buffer')
}

function bufToBase64(bytes) {
  if (typeof Buffer !== 'undefined') {
    return Buffer.from(bytes).toString('base64')
  }
  let bin = ''
  for (const b of bytes) bin += String.fromCharCode(b)
  return btoa(bin)
}

function base64ToBytes(b64) {
  if (typeof Buffer !== 'undefined') {
    return new Uint8Array(Buffer.from(b64, 'base64'))
  }
  const bin = atob(b64)
  const out = new Uint8Array(bin.length)
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i)
  return out
}
