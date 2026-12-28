import { RedDBError } from './errors.js'
import { hashShardKeyToSlot, HASH_SLOT_COUNT, hashShardKeyToRangeKey, HASH_SLOT_GOLDEN_VECTORS, blake3 } from './blake3.js'
import { isReplicaQuery, isSessionQuery, topologyAddress, transactionCommand } from './topology.js'
import { parseUri } from './url.js'
import { mergeAuthFromUri } from './auth.js'
import { rejectEmbeddedUri } from './embedded-rejection.js'
import { CREDENTIALS, CredentialPool, credentialsOf, fullJitterBackoff, isAuthFailure, LOGIN_RATE_LIMITED } from './credentials.js'

export {
  blake3,
  HASH_SLOT_COUNT,
  hashShardKeyToSlot,
  hashShardKeyToRangeKey,
  HASH_SLOT_GOLDEN_VECTORS,
}

const TLS_PROTOCOLS = new Set(['reds', 'https', 'grpcs', 'wss'])
const READ_METHODS = new Set(['get', 'cache.get', 'cache.exists', 'health', 'version', 'auth.whoami'])
const WRITE_METHODS = new Set([
  'insert',
  'bulk_insert',
  'bulkInsert',
  'delete',
  'cache.put',
  'cache.mput',
  'cache.expiry',
  'cache.invalidate',
  'cache.invalidate_prefix',
  'cache.invalidate_tags',
  'cache.flush_namespace',
])

const connectionError = (error) => /^(?:NETWORK|IO|CLOSED|CONNECTION_CLOSED|WS_TRANSPORT|GRPC_14|HTTP_503|ECONN|EPIPE|ETIMEDOUT|ERR_HTTP2)/.test(error?.code ?? '')
  || error instanceof TypeError && /fetch failed|network/i.test(error.message)

const REFRESH_INTERVAL_MS = 30_000
const MAX_MOVED_RETRIES = 4
const settled = (client) => Object.assign(Promise.resolve(client), { resolved: client })

export function parseConnectionMode(raw) {
  if (raw == null || raw === '') return 'read-write'
  const norm = String(raw).trim().toLowerCase()
  if (['read-write', 'read_write', 'readwrite', 'rw'].includes(norm)) return 'read-write'
  if (['read-only', 'read_only', 'readonly', 'ro'].includes(norm)) return 'read-only'
  throw new RedDBError(
    'INVALID_ROUTING_OPTION',
    `invalid connection mode '${raw}' (expected 'read-only' or 'read-write')`,
  )
}

export function parseRoutingMode(raw) {
  if (raw == null || raw === '') return 'auto'
  const norm = String(raw).trim().toLowerCase()
  if (norm === 'auto') return 'auto'
  if (norm === 'direct') return 'direct'
  if (['single-endpoint', 'single_endpoint', 'single'].includes(norm)) return 'single-endpoint'
  throw new RedDBError(
    'INVALID_ROUTING_OPTION',
    `invalid routing mode '${raw}' (expected 'auto', 'direct', or 'single-endpoint')`,
  )
}

function parseBoolOption(key, raw) {
  if (typeof raw === 'boolean') return raw
  const norm = String(raw).trim().toLowerCase()
  if (['true', '1', 'on', 'yes'].includes(norm)) return true
  if (['false', '0', 'off', 'no'].includes(norm)) return false
  throw new RedDBError('INVALID_ROUTING_OPTION', `invalid boolean value '${raw}' for '${key}'`)
}

function parseMaxLagMs(raw) {
  if (raw == null || raw === '') return null
  const num = typeof raw === 'number' ? raw : Number(String(raw).trim())
  if (!Number.isFinite(num) || num < 0 || !Number.isInteger(num)) {
    throw new RedDBError(
      'INVALID_ROUTING_OPTION',
      `invalid maxLagMs '${raw}' (expected non-negative integer)`,
    )
  }
  return num
}

/**
 * Resolve unified `B-118d` connection & routing options from programmatic
 * `options` (highest precedence) and URI query parameters.
 */
export function resolveRoutingOptions(params, options = {}, protocol = 'red') {
  const getParam = (a, b) => {
    if (!params || typeof params.get !== 'function') return undefined
    const v = params.get(a)
    if (v != null && v !== '') return v
    if (b) {
      const alt = params.get(b)
      if (alt != null && alt !== '') return alt
    }
    return undefined
  }

  const rawMode = options.mode !== undefined ? options.mode : getParam('mode')
  const mode = parseConnectionMode(rawMode)

  const rawRouting = options.routing !== undefined ? options.routing : getParam('routing')
  const routing = parseRoutingMode(rawRouting)

  const rawMaxLag = options.maxLagMs !== undefined
    ? options.maxLagMs
    : getParam('maxLagMs', 'max_lag_ms')
  const maxLagMs = parseMaxLagMs(rawMaxLag)

  const rawFallback = options.allowPrimaryFallback !== undefined
    ? options.allowPrimaryFallback
    : getParam('allowPrimaryFallback', 'allow_primary_fallback')
  const allowPrimaryFallback = rawFallback !== undefined
    ? parseBoolOption('allowPrimaryFallback', rawFallback)
    : mode !== 'read-only'

  const rawSeed = options.clusterHttpSeed !== undefined
    ? options.clusterHttpSeed
    : getParam('clusterHttpSeed', 'cluster_http_seed')
  let clusterHttpSeed = null
  if (rawSeed != null && String(rawSeed).trim() !== '') {
    const trimmed = String(rawSeed).trim().replace(/\/$/, '')
    let parsedSeed
    try {
      parsedSeed = new URL(trimmed.includes('://') ? trimmed : `http://${trimmed}`)
    } catch {
      throw new RedDBError('INVALID_ROUTING_OPTION', `invalid clusterHttpSeed '${rawSeed}'`)
    }
    if (parsedSeed.protocol !== 'http:' && parsedSeed.protocol !== 'https:') {
      throw new RedDBError(
        'INVALID_ROUTING_OPTION',
        `clusterHttpSeed must use http:// or https://, got '${rawSeed}'`,
      )
    }
    if (TLS_PROTOCOLS.has(protocol) && parsedSeed.protocol !== 'https:') {
      throw new RedDBError(
        'INVALID_ROUTING_OPTION',
        `TLS connection ('${protocol}') refuses plaintext clusterHttpSeed '${rawSeed}'`,
      )
    }
    clusterHttpSeed = parsedSeed.href.replace(/\/$/, '')
  }

  const forcePrimary = options.forcePrimary === true || getParam('route') === 'primary'

  return {
    mode,
    routing,
    maxLagMs,
    allowPrimaryFallback,
    clusterHttpSeed,
    forcePrimary,
  }
}

function isReadOnlyAllowedSql(sql) {
  if (typeof sql !== 'string') return false
  if (isReplicaQuery(sql)) return true
  const trimmed = sql.trim().replace(/;+\s*$/, '')
  if (!trimmed) return false
  const upper = trimmed.toUpperCase().replace(/\s+/g, ' ')
  if (upper.includes(';')) return false
  if (/^BEGIN\s+READ\s+ONLY$/.test(upper) || /^START TRANSACTION\s+READ\s+ONLY$/.test(upper)) {
    return true
  }
  if (/^(?:COMMIT|ROLLBACK|SHOW\b|EXPLAIN\b|DESCRIBE\b|DESC\b)/.test(upper)) {
    return !/\b(?:INSERT|UPDATE|DELETE|CREATE|ALTER|DROP|COPY|QUEUE)\b/.test(upper)
  }
  return false
}

function normalizeEndpointForProtocol(raw, protocol) {
  if (typeof raw !== 'string' || raw.trim() === '') return null
  const trimmed = raw.trim()
  if (trimmed.includes('://')) {
    try {
      const parsed = new URL(trimmed)
      // Enforce strict TLS no-downgrade: a TLS connection NEVER dials a plaintext peer.
      if (TLS_PROTOCOLS.has(protocol) && !TLS_PROTOCOLS.has(parsed.protocol.slice(0, -1))) {
        return null
      }
      // Rewrite compatible scheme when peer advertises host/port via http vs red only if same security tier?
      // `topologyAddress` enforces exact protocol match; for bare `host:port` below we attach `protocol://`.
      return topologyAddress(trimmed, protocol)
    } catch {
      return null
    }
  }
  return topologyAddress(`${protocol}://${trimmed}`, protocol)
}

/**
 * Pure-JS 16,384-slot routing cache for sharded `/cluster/topology` snapshots
 * and `0x31` `MovedRedirect` frames (`B-118d`).
 */
export class ClusterRoutingCache {
  constructor() {
    /** @type {Map<string, Array<{ collection: string, rangeId: number, slotStart: number, slotEnd: number, ownerId: string, ownerAddr: string, hotMirrorReplicaAddrs: string[], ownershipEpoch: number, catalogVersion: number, shardColumn: string }>>} */
    this.slotRanges = new Map()
    this.hasUnsafePeer = false
  }

  get size() {
    let total = 0
    for (const ranges of this.slotRanges.values()) total += ranges.length
    return total
  }

  applyTopology(json, protocol) {
    if (!json || typeof json !== 'object') return 0
    const isHttp = protocol === 'http' || protocol === 'https'
    const peerAddrById = new Map()
    let sawUnsafe = false

    if (Array.isArray(json.peers)) {
      for (const peer of json.peers) {
        const nodeId = typeof peer?.node_id === 'string' ? peer.node_id : null
        if (!nodeId) continue
        const raw = isHttp
          ? (peer.http_addr ?? peer.addr)
          : (peer.redwire_addr ?? peer.addr)
        if (typeof raw === 'string' && raw.trim() !== '') {
          const normalized = normalizeEndpointForProtocol(raw, protocol)
          if (normalized) peerAddrById.set(nodeId, normalized)
          else sawUnsafe = true
        }
      }
    }

    const byCollection = new Map()
    let count = 0
    if (Array.isArray(json.ranges)) {
      for (const r of json.ranges) {
        const collection = typeof r?.collection === 'string' ? r.collection : ''
        if (!collection) continue
        const ownerId = typeof r.owner_id === 'string' ? r.owner_id : ''
        const rawOwner = isHttp
          ? (r.owner_http_addr ?? r.owner_addr ?? peerAddrById.get(ownerId))
          : (r.owner_redwire_addr ?? peerAddrById.get(ownerId) ?? r.owner_addr)
        if (!rawOwner) continue
        const ownerAddr = normalizeEndpointForProtocol(rawOwner, protocol)
        if (!ownerAddr) {
          sawUnsafe = true
          continue
        }

        const hotMirrorReplicaAddrs = []
        if (Array.isArray(r.hot_mirror_replicas)) {
          for (const rep of r.hot_mirror_replicas) {
            if (typeof rep !== 'string' || rep.trim() === '') continue
            const fromPeer = peerAddrById.get(rep)
            const addr = fromPeer ?? (rep.includes(':') ? normalizeEndpointForProtocol(rep, protocol) : null)
            if (addr) {
              if (!hotMirrorReplicaAddrs.includes(addr)) hotMirrorReplicaAddrs.push(addr)
            } else if (rep.includes('://')) {
              sawUnsafe = true
            }
          }
        }

        const route = {
          collection,
          rangeId: Number(r.range_id ?? 0),
          slotStart: Number(r.slot_start ?? 0),
          slotEnd: Number(r.slot_end ?? HASH_SLOT_COUNT),
          ownerId,
          ownerAddr,
          hotMirrorReplicaAddrs,
          ownershipEpoch: Number(r.ownership_epoch ?? 1),
          catalogVersion: Number(r.catalog_version ?? 1),
          shardColumn: typeof r.shard_column === 'string' ? r.shard_column : 'id',
        }
        if (!byCollection.has(collection)) byCollection.set(collection, [])
        byCollection.get(collection).push(route)
        count++
      }
    }

    for (const [coll, ranges] of byCollection) {
      ranges.sort((a, b) => (a.slotStart - b.slotStart) || (a.rangeId - b.rangeId))
      this.slotRanges.set(coll, ranges)
    }
    this.hasUnsafePeer = sawUnsafe
    return count
  }

  applyMoved(moved, protocol) {
    if (!moved || typeof moved !== 'object') return false
    const collection = moved.collection
    const rangeId = Number(moved.range_id)
    const rawOwner = moved.owner_addr ?? moved.owner_redwire_addr
    const ownerAddr = normalizeEndpointForProtocol(rawOwner, protocol)
    if (!collection || !ownerAddr) return false
    const epoch = Number(moved.ownership_epoch ?? 0)
    const catalogVersion = Number(moved.catalog_version ?? 0)
    const ranges = this.slotRanges.get(collection)
    if (!ranges) return false
    let updated = false
    for (const route of ranges) {
      if (
        route.rangeId === rangeId
        && route.ownershipEpoch <= epoch
        && route.catalogVersion <= catalogVersion
      ) {
        route.ownerAddr = ownerAddr
        route.ownershipEpoch = epoch
        route.catalogVersion = catalogVersion
        updated = true
      }
    }
    return updated
  }

  routeKey(collection, shardKey) {
    const ranges = this.slotRanges.get(collection)
    if (!ranges || ranges.length === 0) return null
    const slot = hashShardKeyToSlot(shardKey)
    for (const route of ranges) {
      if (slot >= route.slotStart && slot < route.slotEnd) {
        return route
      }
    }
    return null
  }
}

/**
 * `hooks` ({ now, random, login, fetch }) are test seams; `connect()` passes none.
 * Every transport of the connection authenticates through one credential
 * pool: the password is exchanged for a session token once and that token
 * is reused by discovery, endpoints, replicas and streams until near expiry.
 */
export async function connectRouted(uri, options, connectDirect, hooks = {}) {
  rejectEmbeddedUri(uri)
  const parsed = parseUri(uri, Boolean(options.tls))
  const protocol = { redws: 'ws', redwss: 'wss' }[parsed.kind] ?? parsed.kind
  const resolved = resolveRoutingOptions(parsed.params, options, protocol)

  const credentials = new CredentialPool(mergeAuthFromUri(parsed, options.auth), hooks)
  const direct = {
    ...options,
    readOnly: resolved.mode === 'read-only',
    [CREDENTIALS]: credentials,
  }
  const db = await connectDirect(uri, direct)
  const seed = topologyAddress(`${protocol}://${parsed.host}:${parsed.port}${parsed.path ?? ''}`, protocol)
  const dial = async (address, signal) => {
    const target = new URL(address)
    target.search = parsed.params?.toString() ?? ''
    return (await connectDirect(target.href, { ...direct, signal }, true)).client
  }
  const router = new RoutingClient(seed, db.client, dial, protocol, {
    forcePrimary: resolved.forcePrimary,
    mode: resolved.mode,
    routing: resolved.routing,
    maxLagMs: resolved.maxLagMs,
    allowPrimaryFallback: resolved.allowPrimaryFallback,
    clusterHttpSeed: resolved.clusterHttpSeed,
    clusterHttpFetch: hooks.fetch ?? options.fetch,
    now: hooks.now,
    random: hooks.random,
  })
  try {
    db.client = await router.initialize()
    // Helper clients retain the low-level transport supplied at construction.
    // Build a fresh facade so every helper shares the routing lifecycle.
    return new db.constructor(db.client)
  } catch (error) {
    await router.close().catch(() => {})
    throw error
  }
}

/** Same routing lifecycle for TCP/TLS, HTTP(S), gRPC(S), and WS(S).
 * Refresh runs before the next operation after 30 seconds or an I/O error.
 * A failed refresh backs off exponentially (full jitter, 1 s doubling to a
 * 30 s cap) before the next attempt; a successful one resets the backoff.
 * Discovery asks the already-open client for an address when there is one
 * and only dials when there is no live connection.
 * Writes are never replayed after transport errors, including after a primary change.
 */
export class RoutingClient {
  constructor(
    seed,
    client,
    dial,
    protocol,
    {
      forcePrimary = false,
      mode = 'read-write',
      routing = 'auto',
      maxLagMs = null,
      allowPrimaryFallback = undefined,
      clusterHttpSeed = null,
      clusterHttpFetch = undefined,
      now = Date.now,
      random = Math.random,
    } = {},
  ) {
    this.seed = seed
    this.primary = seed
    this.protocol = protocol
    this.dial = dial
    this.clients = new Map([[seed, settled(client)]])
    this.active = new Map()
    this.queues = new Map()
    this.streams = new Set()
    this.replicas = []
    this.replicaLagMs = new Map()
    this.nextReplica = 0
    this.refreshAt = 0
    this.refreshNotBefore = 0
    this.refreshFailures = 0
    this.now = now ?? Date.now
    this.random = random ?? Math.random
    this.forcePrimary = forcePrimary
    this.mode = parseConnectionMode(mode)
    this.requestedRouting = parseRoutingMode(routing)
    this.effectiveRouting = this.requestedRouting === 'single-endpoint' ? 'single-endpoint' : 'direct'
    this.maxLagMs = parseMaxLagMs(maxLagMs)
    this.allowPrimaryFallback = allowPrimaryFallback !== undefined
      ? parseBoolOption('allowPrimaryFallback', allowPrimaryFallback)
      : this.mode !== 'read-only'
    this.clusterHttpSeed = clusterHttpSeed
    this.clusterHttpFetch = clusterHttpFetch ?? (typeof fetch === 'function' ? fetch : null)
    this.clusterCache = new ClusterRoutingCache()
    this.clusterRefreshedAt = 0
    this.transactionEndpoint = null
    this.sessionEndpoint = null
    this.sessionError = null
    this.refreshing = null
    this.closed = false
    this.binaryQueryParams = client.binaryQueryParams === true
    this.nativeQueueWait = client.nativeQueueWait === true
  }

  get connectionMode() {
    return this.mode
  }

  get effectiveRoutingMode() {
    return this.effectiveRouting
  }

  async initialize() {
    if (this.requestedRouting === 'single-endpoint') {
      this.effectiveRouting = 'single-endpoint'
      return this
    }
    await this.refresh()
    if (this.clusterHttpSeed && this.effectiveRouting === 'direct') {
      await this.refreshClusterTopology({ probeReachability: this.requestedRouting === 'auto' })
    }
    return this
  }

  async endpoint(address) {
    if (this.closed) throw new RedDBError('CLOSED', 'connection is closed')
    if (this.effectiveRouting === 'single-endpoint' && address !== this.seed) {
      throw new RedDBError('ROUTING_PINNED', `single-endpoint mode refuses to dial peer '${address}'`)
    }
    if (!this.clients.has(address)) {
      const pending = this.connectEndpoint(address).then((client) => {
        pending.resolved = client
        return client
      }, (error) => {
        this.clients.delete(address)
        throw error
      })
      this.clients.set(address, pending)
    }
    return this.clients.get(address)
  }

  /** An open client for `address` that discovery may borrow, or null. */
  liveClient(address) {
    const client = this.clients.get(address)?.resolved
    if (!client || client.closed === true) return null
    // RedWire answers in order on one socket: never queue discovery behind
    // an in-flight call (e.g. a long queue wait); use a side connection.
    if (client.binaryQueryParams && this.active.get(address)) return null
    return client
  }

  /** Requests a refresh before the next operation, honouring the backoff window. */
  requestRefresh() {
    this.refreshAt = Math.min(this.refreshAt, this.refreshNotBefore)
  }

  /**
   * Run `run()` with the client's session token current. HTTP and gRPC send
   * the token on every request, so follow renewals; an auth failure renews
   * the token once (shared by concurrent failures) and retries once. The
   * request was rejected before execution, so even writes are safe to retry.
   */
  async authed(client, run, signal) {
    signal?.throwIfAborted()
    const credentials = credentialsOf(client)
    if (!credentials?.renewable || typeof client.setToken !== 'function') return run()
    const token = await credentials.token()
    signal?.throwIfAborted()
    if (client.token !== token) client.setToken(token)
    let result
    try {
      result = await run()
    } catch (error) {
      signal?.throwIfAborted()
      if (!isAuthFailure(error)) throw error
      const renewed = await credentials.renew(token, error)
      signal?.throwIfAborted()
      if (client.token !== renewed) client.setToken(renewed)
      result = await run()
      credentials.accepted(renewed)
      return result
    }
    credentials.accepted(token)
    return result
  }

  /** RedWire clients take one request at a time; others multiplex. */
  serial(address, client, run) {
    if (!client.binaryQueryParams) return run()
    const previous = this.queues.get(address) ?? Promise.resolve()
    const result = previous.then(() => {
      if (this.sessionError) throw this.sessionError
      return run()
    })
    this.queues.set(address, result.catch(() => {}))
    return result
  }

  async connectEndpoint(address) {
    const controller = new AbortController()
    let client
    let ready = false
    let timer
    const connect = this.dial(address, controller.signal).then(async (transport) => {
      client = transport
      if (controller.signal.aborted || this.closed) {
        await client.close()
        throw new RedDBError('CLOSED', 'connection was closed while connecting')
      }
      if (['http', 'https', 'grpc', 'grpcs'].includes(this.protocol)) {
        await this.authed(client, () => client.call('health', { signal: controller.signal }))
      }
      return client
    })
    try {
      const endpoint = await Promise.race([connect, new Promise((_, reject) => {
        timer = setTimeout(() => {
          controller.abort()
          reject(new RedDBError('ETIMEDOUT', 'endpoint connection timed out'))
        }, 5000)
      })])
      ready = true
      return endpoint
    } finally {
      clearTimeout(timer)
      if (!ready) { controller.abort(); await client?.close() }
    }
  }

  async refresh() {
    if (this.effectiveRouting === 'single-endpoint') return
    if (this.transactionEndpoint || this.sessionEndpoint || this.closed) return
    if (this.refreshing) return this.refreshing
    this.refreshing = this.refreshMembership().finally(() => { this.refreshing = null })
    return this.refreshing
  }

  async refreshMembership() {
    this.refreshAt = this.now() + REFRESH_INTERVAL_MS
    let answered
    try {
      answered = await this.discoverMembership()
    } catch (error) {
      this.refreshFailed()
      throw error
    }
    if (!answered) return this.refreshFailed()
    this.refreshFailures = 0
    this.refreshNotBefore = 0
  }

  refreshFailed() {
    this.refreshNotBefore = this.now() + fullJitterBackoff(this.refreshFailures++, this.random)
    this.refreshAt = this.refreshNotBefore
  }

  /** True when some node answered (including "no discovery RPC"). */
  async discoverMembership() {
    let answered = false
    let sawUnreachableOrUnsafePrimary = false
    const candidates = [...new Set([this.primary, this.seed, ...this.replicas])]
    for (let index = 0; index < Math.min(candidates.length, 258); index++) {
      const address = candidates[index]
      try {
        const topology = await this.discover(address)
        if (!topology || topology.version !== 1) { answered = true; continue }
        const rawPrimary = topology.primary?.addr
        const primary = topologyAddress(rawPrimary, this.protocol)
        if (!primary) {
          answered = true
          if (rawPrimary) sawUnreachableOrUnsafePrimary = true
          continue
        }
        // A replica bootstrap tells us where the primary is. Ask that primary
        // for its full authenticated advertisement in the same refresh.
        if (primary !== address && !candidates.includes(primary)) candidates.push(primary)
        try {
          await this.endpoint(primary)
        } catch (err) {
          if (primary !== this.seed) sawUnreachableOrUnsafePrimary = true
          throw err
        }
        const rawReplicas = Array.isArray(topology.replicas) ? topology.replicas.slice(0, 256) : []
        const healthyReplicas = rawReplicas.filter(
          (replica) => replica.healthy === true && replica.rebootstrapping !== true,
        )
        const replicaCandidates = healthyReplicas
          .map((replica) => ({ ...replica, addr: topologyAddress(replica.addr, this.protocol) }))
          .filter((replica) => replica.addr && replica.addr !== primary)
        const ready = await Promise.allSettled(replicaCandidates.map(async (replica) => {
          await this.endpoint(replica.addr)
          return replica
        }))
        const replicas = ready.filter((result) => result.status === 'fulfilled').map((result) => result.value)
        const replicaLagMs = new Map(replicas.map((replica) => [replica.addr, replica.lag_ms]))
        this.primary = primary
        this.replicaLagMs = replicaLagMs
        this.replicas = replicas.map((replica) => replica.addr)
        if (primary === address) {
          await this.prune()
          return true
        }
      } catch (error) {
        // Old servers have no discovery RPC. Keep the seed usable; the next
        // refresh also probes known replicas if the writer is unavailable.
        if (error?.code === 'HTTP_401' || error?.code === 'GRPC_16') throw error
        // Anything but I/O, auth and login rate limiting proves the node answered.
        if (!connectionError(error) && !isAuthFailure(error) && error?.code !== LOGIN_RATE_LIMITED
          && error?.status !== 429) answered = true
      }
    }
    if (this.requestedRouting === 'auto' && sawUnreachableOrUnsafePrimary) {
      // Seed advertised a primary peer that is unreachable or TLS-downgraded
      // (e.g. private pod IP behind an LB). Degrade cleanly to single-endpoint
      // with zero dial storms.
      this.primary = this.seed
      this.replicas = []
      this.replicaLagMs = new Map()
      this.effectiveRouting = 'single-endpoint'
      return true
    }
    return answered
  }

  async fetchClusterTopologyPayload() {
    if (this.clusterHttpSeed) {
      if (!this.clusterHttpFetch) return null
      const seedClient = this.clients.get(this.seed)?.resolved
      const credentials = seedClient ? credentialsOf(seedClient) : null
      const headers = {}
      const token = credentials ? await credentials.token().catch(() => null) : seedClient?.token
      if (token) headers.authorization = `Bearer ${token}`
      if (this.mode === 'read-only') headers['x-reddb-read-only'] = 'true'
      const controller = new AbortController()
      const timer = setTimeout(() => controller.abort(), 5000)
      try {
        const resp = await this.clusterHttpFetch(`${this.clusterHttpSeed}/cluster/topology`, {
          method: 'GET',
          headers,
          signal: controller.signal,
        })
        if (!resp || resp.status === 404 || !resp.ok) return null
        return await resp.json()
      } catch {
        return null
      } finally {
        clearTimeout(timer)
      }
    }
    if (this.protocol === 'http' || this.protocol === 'https') {
      try {
        const client = await this.endpoint(this.seed)
        return await this.authed(client, () => client.call('cluster_topology', {}))
      } catch {
        return null
      }
    }
    return null
  }

  async refreshClusterTopology({ probeReachability = false } = {}) {
    if (this.effectiveRouting === 'single-endpoint') return 0
    const json = await this.fetchClusterTopologyPayload()
    this.clusterRefreshedAt = this.now()
    if (!json) return 0
    const count = this.clusterCache.applyTopology(json, this.protocol)
    if (this.requestedRouting === 'auto') {
      if (count === 0 && this.clusterCache.hasUnsafePeer) {
        this.effectiveRouting = 'single-endpoint'
        return 0
      }
      if (probeReachability && count > 0) {
        const addrs = new Set()
        for (const ranges of this.clusterCache.slotRanges.values()) {
          for (const r of ranges) {
            if (this.mode === 'read-only') {
              for (const rep of r.hotMirrorReplicaAddrs) addrs.add(rep)
              if (this.allowPrimaryFallback) addrs.add(r.ownerAddr)
            } else {
              addrs.add(r.ownerAddr)
            }
          }
        }
        if (addrs.size > 0) {
          let reachable = 0
          for (const addr of addrs) {
            try {
              await this.endpoint(addr)
              reachable++
              break
            } catch {
              // continue probing remaining advertised cluster peers
            }
          }
          if (reachable === 0) {
            this.effectiveRouting = 'single-endpoint'
            return 0
          }
        }
      }
    }
    return count
  }

  async discover(address) {
    const known = this.clients.get(address)?.resolved
    if (known?.closed === true && !this.active.get(address)) await this.forget(address, known)
    const live = this.liveClient(address)
    if (live) {
      try {
        return await this.deadline((signal) => this.authed(live, () => this.serial(address, live, () => {
          if (signal.aborted) throw new RedDBError('ETIMEDOUT', 'topology refresh timed out')
          return live.call('topology', { transport: this.protocol, signal })
        })), 'topology refresh timed out')
      } catch (error) {
        // A slow server is not helped by another connection.
        if (error?.code === 'ETIMEDOUT' || !connectionError(error)) throw error
        if (!this.active.get(address)) await this.forget(address, live)
      }
    }
    return this.discoverByDial(address)
  }

  /** Drop a dead client so the next dial for `address` replaces it. */
  async forget(address, client) {
    if (this.clients.get(address)?.resolved !== client) return
    this.clients.delete(address)
    this.queues.delete(address)
    await Promise.resolve().then(() => client.close()).catch(() => {})
  }

  async deadline(run, message) {
    const controller = new AbortController()
    let timer
    try {
      return await Promise.race([run(controller.signal), new Promise((_, reject) => {
        timer = setTimeout(() => {
          controller.abort()
          reject(new RedDBError('ETIMEDOUT', message))
        }, 5000)
      })])
    } finally {
      clearTimeout(timer)
    }
  }

  async discoverByDial(address) {
    const controller = new AbortController()
    let client
    let finished = false
    let adopted = false
    let timer
    const request = this.dial(address, controller.signal).then(async (transport) => {
      client = transport
      if (finished) { await client.close(); return null }
      const topology = await this.authed(client, () => client.call('topology', { transport: this.protocol, signal: controller.signal }))
      // Keep the connection as this address's endpoint instead of dialing
      // (and authenticating) a second one right after.
      if (!finished && !this.closed && !this.clients.has(address)) {
        this.clients.set(address, settled(client))
        adopted = true
      }
      return topology
    })
    try {
      return await Promise.race([request, new Promise((_, reject) => {
        timer = setTimeout(() => {
          controller.abort()
          reject(new RedDBError('ETIMEDOUT', 'topology refresh timed out'))
        }, 5000)
      })])
    } finally {
      finished = true
      clearTimeout(timer)
      if (!adopted) {
        controller.abort()
        await client?.close()
      }
    }
  }

  async prune() {
    for (const [address, pending] of this.clients) {
      if (address === this.seed || address === this.primary || this.replicas.includes(address)
        || this.active.get(address)) continue
      this.clients.delete(address)
      this.queues.delete(address)
      this.active.delete(address)
      await pending.then((client) => client.close()).catch(() => {})
    }
  }

  async invoke(address, method, params) {
    this.active.set(address, (this.active.get(address) ?? 0) + 1)
    try {
      const client = await this.endpoint(address)
      return await this.authed(client, () => this.serial(address, client, () => client.call(method, params)))
    } finally {
      this.active.set(address, this.active.get(address) - 1)
    }
  }

  enforceReadOnly(method, params) {
    if (this.mode !== 'read-only') return
    if (WRITE_METHODS.has(method)) {
      throw new RedDBError('READ_ONLY', `write method '${method}' is rejected on a read-only connection`)
    }
    if (method === 'query' && !isReadOnlyAllowedSql(params?.sql ?? '')) {
      throw new RedDBError('READ_ONLY', 'write or read-write statement rejected on a read-only connection')
    }
  }

  selectEligibleReplicas(options) {
    if (options?.consistency === 'strong') return []
    const effectiveMaxLag = options?.consistency === 'bounded_staleness'
      ? options.maxLagMs
      : this.maxLagMs
    if (effectiveMaxLag != null) {
      return this.replicas.filter((replica) => {
        const lag = this.replicaLagMs.get(replica)
        return lag !== undefined && lag <= effectiveMaxLag
      })
    }
    return this.replicas
  }

  queryWithOptions(sql, options, params) {
    return this.call('query', { sql, params, readOptions: options ?? { consistency: 'strong' } })
  }

  /**
   * Execute a single-key sharded query routed by 16,384-slot BLAKE3 hash of
   * `(collection, shardKey)`:
   * - `single-endpoint`: pins strictly to seed endpoint (zero peer dials).
   * - `direct`: routes directly to range owner (or `hot_mirror_replicas` when
   *   `mode === 'read-only'`), handles `0x31` `MovedRedirect` / HTTP `421` with
   *   cache update + bounded retry, and NEVER auto-retries ambiguous writes
   *   after transport errors.
   */
  async queryForKey(collection, shardKey, sql, params) {
    if (this.closed) throw new RedDBError('CLOSED', 'connection is closed')
    if (this.sessionError) throw this.sessionError
    this.enforceReadOnly('query', { sql })
    const queryParams = params != null ? { sql, params } : { sql }

    if (this.effectiveRouting === 'single-endpoint' || this.transactionEndpoint || this.sessionEndpoint) {
      const target = this.transactionEndpoint ?? this.sessionEndpoint ?? this.seed
      return this.invoke(target, 'query', queryParams)
    }

    if (this.clusterCache.size === 0 || this.now() - this.clusterRefreshedAt >= REFRESH_INTERVAL_MS) {
      await this.refreshClusterTopology()
    }
    if (this.effectiveRouting === 'single-endpoint') {
      return this.invoke(this.seed, 'query', queryParams)
    }

    const isRead = isReplicaQuery(sql)
    let route = this.clusterCache.routeKey(collection, shardKey)
    if (!route) {
      await this.refreshClusterTopology()
      route = this.clusterCache.routeKey(collection, shardKey)
    }
    if (!route) {
      if (this.mode === 'read-only' && !this.allowPrimaryFallback) {
        throw new RedDBError(
          'READ_ONLY',
          `no sharded route cached for collection '${collection}' and allowPrimaryFallback is false`,
        )
      }
      return this.call('query', queryParams)
    }

    const pickTarget = (currentRoute) => {
      if (this.mode === 'read-only') {
        if (currentRoute.hotMirrorReplicaAddrs.length > 0) {
          const idx = this.nextReplica++ % currentRoute.hotMirrorReplicaAddrs.length
          return { addr: currentRoute.hotMirrorReplicaAddrs[idx], isReplica: true }
        }
        if (!this.allowPrimaryFallback) {
          throw new RedDBError(
            'READ_ONLY',
            `no hot_mirror_replicas available for collection '${collection}' and allowPrimaryFallback is false`,
          )
        }
      }
      return { addr: currentRoute.ownerAddr, isReplica: false }
    }

    let attempt = 0
    for (;;) {
      const { addr, isReplica } = pickTarget(route)
      try {
        return await this.invoke(addr, 'query', queryParams)
      } catch (error) {
        if (error?.code === 'MOVED' && attempt < MAX_MOVED_RETRIES) {
          // NEVER auto-retry a MOVED redirect whose reason is "transaction":
          // replaying a transactional query on another node outside its active
          // transaction would violate atomicity. Treat as terminal!
          const movedReason = String(error.data?.reason ?? error.message ?? '').trim().toLowerCase()
          if (movedReason === 'transaction') {
            throw error
          }
          attempt++
          const updated = this.clusterCache.applyMoved(error.data, this.protocol)
          if (!updated) {
            await this.refreshClusterTopology()
          }
          const nextRoute = this.clusterCache.routeKey(collection, shardKey)
          if (nextRoute) {
            route = nextRoute
            continue
          }
          const fallbackAddr = normalizeEndpointForProtocol(
            error.data?.owner_addr ?? error.data?.owner_redwire_addr,
            this.protocol,
          )
          if (fallbackAddr && (this.mode !== 'read-only' || this.allowPrimaryFallback)) {
            route = { ...route, ownerAddr: fallbackAddr, hotMirrorReplicaAddrs: [] }
            continue
          }
          throw error
        }
        if (!connectionError(error)) throw error
        if (!this.active.get(addr)) {
          const failed = this.clients.get(addr)
          this.clients.delete(addr)
          this.queues.delete(addr)
          await failed?.then((client) => client.close()).catch(() => {})
        }
        // NEVER auto-retry ambiguous writes after transport errors!
        if (!isRead || attempt >= 1) throw error
        attempt++
        if (isReplica && route.hotMirrorReplicaAddrs.length > 1) {
          route = {
            ...route,
            hotMirrorReplicaAddrs: route.hotMirrorReplicaAddrs.filter((a) => a !== addr),
          }
          continue
        }
        await this.refreshClusterTopology()
        const refreshed = this.clusterCache.routeKey(collection, shardKey)
        if (!refreshed) throw error
        route = refreshed
      }
    }
  }

  async call(method, params = {}) {
    if (this.closed) throw new RedDBError('CLOSED', 'connection is closed')
    if (this.sessionError) throw this.sessionError
    this.enforceReadOnly(method, params)

    const command = method === 'query' ? transactionCommand(params.sql ?? '') : null
    const options = params.readOptions
    if (options != null && (typeof options !== 'object' || !['strong', 'local', 'bounded_staleness'].includes(options.consistency)
      || options.consistency === 'bounded_staleness'
        && (!Number.isFinite(options.maxLagMs) || options.maxLagMs < 0))) {
      throw new RedDBError('CONSISTENCY_UNSUPPORTED', 'unsupported read consistency')
    }

    if (this.effectiveRouting === 'single-endpoint') {
      return this.invoke(this.seed, method, params)
    }

    if (!this.transactionEndpoint && !this.sessionEndpoint && this.now() >= this.refreshAt) await this.refresh()
    if (this.effectiveRouting === 'single-endpoint') {
      return this.invoke(this.seed, method, params)
    }

    const isReadSql = method === 'query' && isReplicaQuery(params.sql)
    const read = READ_METHODS.has(method)
      || (isReadSql && (options != null || this.mode === 'read-only'))
    const replicas = this.selectEligibleReplicas(options)

    let address
    if (this.transactionEndpoint ?? this.sessionEndpoint) {
      address = this.transactionEndpoint ?? this.sessionEndpoint
    } else if (read && !this.forcePrimary && replicas.length > 0) {
      address = replicas[this.nextReplica++ % replicas.length]
    } else if (this.mode === 'read-only' && !this.allowPrimaryFallback) {
      if (this.replicas.length === 0 && this.primary === this.seed && this.forcePrimary === false && options?.consistency === 'strong') {
        throw new RedDBError('READ_ONLY', 'strong read requires primary, which is forbidden when allowPrimaryFallback is false')
      }
      throw new RedDBError(
        'READ_ONLY',
        'no healthy lag-eligible replica available and allowPrimaryFallback is false',
      )
    } else {
      address = this.primary
    }

    if (command === 'BEGIN' || command === 'START TRANSACTION') this.transactionEndpoint = address
    if (method === 'query' && isSessionQuery(params.sql)) this.sessionEndpoint = address
    try {
      const result = await this.invoke(address, method, params)
      if (command === 'COMMIT' || command === 'ROLLBACK') this.transactionEndpoint = null
      return result
    } catch (error) {
      if (!connectionError(error)) throw error
      this.requestRefresh()
      if (this.transactionEndpoint || this.sessionEndpoint) throw error
      // Only proven reads can be retried. A write may already be committed.
      if (!this.active.get(address)) {
        const failed = this.clients.get(address)
        this.clients.delete(address)
        this.queues.delete(address)
        await failed?.then((client) => client.close()).catch(() => {})
      }
      if (!read) throw error
      this.replicas = this.replicas.filter((replica) => replica !== address)
      if (this.now() >= this.refreshAt) await this.refresh()
      const remaining = this.selectEligibleReplicas(options).filter((replica) => replica !== address)
      if (remaining.length > 0 && !this.forcePrimary) {
        return this.invoke(remaining[this.nextReplica++ % remaining.length], method, params)
      }
      if (this.mode === 'read-only' && !this.allowPrimaryFallback) {
        throw new RedDBError(
          'READ_ONLY',
          'replica failed and allowPrimaryFallback is false',
        )
      }
      return this.invoke(this.primary, method, params)
    }
  }

  get kvWatchSignal() {
    this.watchClose ??= new AbortController()
    return this.watchClose.signal
  }

  async kvWatchPage(read, signal) {
    if (this.closed) throw new RedDBError('CLOSED', 'connection is closed')
    if (this.sessionError) throw this.sessionError
    if (this.protocol !== 'http' && this.protocol !== 'https') {
      throw new RedDBError('UNSUPPORTED_TRANSPORT', 'kv.watch requires the HTTP transport')
    }
    const pinned = this.transactionEndpoint ?? this.sessionEndpoint
    const needsReplica = this.mode === 'read-only' && !this.allowPrimaryFallback
    const canUseSeed = this.effectiveRouting === 'single-endpoint'
      || (this.primary === this.seed && !needsReplica)
    if (pinned ? pinned !== this.seed : !canUseSeed) {
      throw new RedDBError('ROUTING_PINNED', 'kv.watch needs a stable HTTP endpoint. Use routing=single-endpoint')
    }
    const client = await this.endpoint(this.seed)
    return this.authed(client, () => read(client), signal)
  }

  async streamSelect(options) {
    const { session, finish } = await this.openStream('streamSelect', options)
    return {
      async *[Symbol.asyncIterator]() {
        let completed = false
        try {
          for await (const frame of session) {
            // The public Node/Web wrappers stop consuming at the terminal
            // frame; release before yielding rather than waiting for next().
            if (frame.type === 'end') { completed = true; await finish() }
            yield frame
            if (frame.type === 'end') return
          }
          completed = true
        }
        catch (error) { await finish(error); throw error }
        finally { await finish(undefined, !completed) }
      },
      async cancel(reason) {
        try { return await session.cancel(reason) }
        catch (error) { await finish(error); throw error }
        finally { await finish(undefined, true) }
      },
    }
  }

  async streamInput(options) {
    if (this.mode === 'read-only') {
      throw new RedDBError('READ_ONLY', 'inputStream is rejected on a read-only connection')
    }
    const { session, finish } = await this.openStream('streamInput', options)
    return {
      async write(row) {
        try { return await session.write(row) }
        catch (error) { await finish(error); throw error }
      },
      async close() {
        try { return await session.close() }
        catch (error) { await finish(error); throw error }
        finally { await finish() }
      },
      async cancel(reason) {
        try { return await session.cancel(reason) }
        catch (error) { await finish(error); throw error }
        finally { await finish(undefined, true) }
      },
    }
  }

  async openStream(method, options) {
    if (this.closed) throw new RedDBError('CLOSED', 'connection is closed')
    if (this.sessionError) throw this.sessionError
    if (method === 'streamInput' && this.mode === 'read-only') {
      throw new RedDBError('READ_ONLY', 'inputStream is rejected on a read-only connection')
    }
    if (this.effectiveRouting !== 'single-endpoint' && this.now() >= this.refreshAt) await this.refresh()
    const pinned = this.transactionEndpoint ?? this.sessionEndpoint
    let address
    if (this.effectiveRouting === 'single-endpoint') {
      address = pinned ?? this.seed
    } else if (pinned) {
      address = pinned
    } else if (method === 'streamSelect' && this.mode === 'read-only') {
      const replicas = this.selectEligibleReplicas(null)
      if (replicas.length > 0 && !this.forcePrimary) {
        address = replicas[this.nextReplica++ % replicas.length]
      } else if (!this.allowPrimaryFallback) {
        throw new RedDBError(
          'READ_ONLY',
          'no healthy lag-eligible replica available for streamSelect and allowPrimaryFallback is false',
        )
      } else {
        address = this.primary
      }
    } else {
      address = this.primary
    }
    // Independent streams own a connection until completion. Session streams
    // must share their pinned connection and hold its binary request queue.
    let client
    let unlock
    let session
    let finished = false
    this.active.set(address, (this.active.get(address) ?? 0) + 1)
    const stop = async () => {
      try { await session?.cancel() }
      finally { await finish(undefined, true) }
    }
    const finish = async (error, aborted = false) => {
      if (finished) return
      finished = true
      this.streams.delete(stop)
      if (connectionError(error)) this.requestRefresh()
      this.active.set(address, this.active.get(address) - 1)
      try {
        if (pinned && client?.binaryQueryParams && (error || aborted)) {
          // StreamCancel does not drain terminal frames. Retire this session
          // rather than let its next query consume a stale stream reply.
          this.sessionError = new RedDBError('SESSION_CLOSED', 'binary session closed after an interrupted stream')
          await client.close()
        } else if (!pinned) await client?.close()
      } finally { unlock?.() }
    }
    this.streams.add(stop)
    try {
      client = pinned ? await this.endpoint(address) : await this.dial(address)
      if (finished || this.closed) {
        if (!pinned) await client.close()
        throw new RedDBError('CLOSED', 'connection is closed')
      }
      if (pinned && client.binaryQueryParams) {
        const previous = this.queues.get(address) ?? Promise.resolve()
        const released = new Promise((resolve) => { unlock = resolve })
        this.queues.set(address, previous.then(() => released))
        await previous
      }
      session = await this.authed(client, () => client[method](options))
      if (finished || this.closed) {
        await session.cancel()
        throw new RedDBError('CLOSED', 'connection is closed')
      }
      return { session, finish }
    } catch (error) {
      await finish(error)
      throw error
    }
  }

  async close() {
    this.closed = true
    this.watchClose?.abort(new RedDBError('CLOSED', 'connection is closed'))
    const results = await Promise.allSettled([...this.streams].map((stop) => stop()).concat([...this.clients.values()].map(async (pending) => {
      const client = await pending
      await client.close()
    })))
    this.clients.clear()
    this.active.clear()
    this.queues.clear()
    const failed = results.find((result) => result.status === 'rejected')
    if (failed) throw failed.reason
  }
}
