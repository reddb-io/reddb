import { RedDBError } from './errors.js'
import { isReplicaQuery, isSessionQuery, topologyAddress, transactionCommand } from './topology.js'
import { parseUri } from './url.js'
import { mergeAuthFromUri } from './auth.js'
import { rejectEmbeddedUri } from './embedded-rejection.js'
import { CREDENTIALS, CredentialPool, credentialsOf, fullJitterBackoff, isAuthFailure, LOGIN_RATE_LIMITED } from './credentials.js'

/**
 * `hooks` ({ now, random, login }) are test seams; `connect()` passes none.
 * Every transport of the connection authenticates through one credential
 * pool: the password is exchanged for a session token once and that token
 * is reused by discovery, endpoints, replicas and streams until near expiry.
 */
export async function connectRouted(uri, options, connectDirect, hooks = {}) {
  rejectEmbeddedUri(uri)
  const parsed = parseUri(uri)
  const credentials = new CredentialPool(mergeAuthFromUri(parsed, options.auth), hooks)
  const direct = { ...options, [CREDENTIALS]: credentials }
  const db = await connectDirect(uri, direct)
  let protocol = { redws: 'ws', redwss: 'wss' }[parsed.kind] ?? parsed.kind
  if (protocol === 'red' && (options.tls || ['true', '1'].includes(parsed.params?.get('tls')))) protocol = 'reds'
  const seed = topologyAddress(`${protocol}://${parsed.host}:${parsed.port}${parsed.path ?? ''}`, protocol)
  const dial = async (address, signal) => {
    const target = new URL(address)
    target.search = parsed.params?.toString() ?? ''
    return (await connectDirect(target.href, { ...direct, signal }, true)).client
  }
  const router = new RoutingClient(seed, db.client, dial, protocol, {
    forcePrimary: parsed.params?.get('route') === 'primary',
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

const READ_METHODS = new Set(['get', 'cache.get', 'cache.exists'])
const connectionError = (error) => /^(?:NETWORK|IO|CLOSED|CONNECTION_CLOSED|WS_TRANSPORT|GRPC_14|HTTP_503|ECONN|EPIPE|ETIMEDOUT|ERR_HTTP2)/.test(error?.code ?? '')
  || error instanceof TypeError && /fetch failed|network/i.test(error.message)

const REFRESH_INTERVAL_MS = 30_000
const settled = (client) => Object.assign(Promise.resolve(client), { resolved: client })

/** Same routing lifecycle for TCP/TLS, HTTP(S), gRPC(S), and WS(S).
 * Refresh runs before the next operation after 30 seconds or an I/O error.
 * A failed refresh backs off exponentially (full jitter, 1 s doubling to a
 * 30 s cap) before the next attempt; a successful one resets the backoff.
 * Discovery asks the already-open client for an address when there is one
 * and only dials when there is no live connection.
 * Writes are never replayed, including after a primary change.
 */
export class RoutingClient {
  constructor(seed, client, dial, protocol, { forcePrimary = false, now = Date.now, random = Math.random } = {}) {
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
    this.transactionEndpoint = null
    this.sessionEndpoint = null
    this.sessionError = null
    this.refreshing = null
    this.closed = false
    this.binaryQueryParams = client.binaryQueryParams === true
    this.nativeQueueWait = client.nativeQueueWait === true
  }

  async initialize() {
    await this.refresh()
    return this
  }

  async endpoint(address) {
    if (this.closed) throw new RedDBError('CLOSED', 'connection is closed')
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
  async authed(client, run) {
    const credentials = credentialsOf(client)
    if (!credentials?.renewable || typeof client.setToken !== 'function') return run()
    const token = await credentials.token()
    if (client.token !== token) client.setToken(token)
    let result
    try {
      result = await run()
    } catch (error) {
      if (!isAuthFailure(error)) throw error
      const renewed = await credentials.renew(token, error)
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
    const candidates = [...new Set([this.primary, this.seed, ...this.replicas])]
    for (let index = 0; index < Math.min(candidates.length, 258); index++) {
      const address = candidates[index]
      try {
        const topology = await this.discover(address)
        if (!topology || topology.version !== 1) { answered = true; continue }
        const primary = topologyAddress(topology.primary?.addr, this.protocol)
        if (!primary) { answered = true; continue }
        // A replica bootstrap tells us where the primary is. Ask that primary
        // for its full authenticated advertisement in the same refresh.
        if (primary !== address && !candidates.includes(primary)) candidates.push(primary)
        await this.endpoint(primary)
        const replicaCandidates = (Array.isArray(topology.replicas) ? topology.replicas.slice(0, 256) : [])
          .filter((replica) => replica.healthy === true && replica.rebootstrapping !== true)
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
    return answered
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

  queryWithOptions(sql, options, params) {
    return this.call('query', { sql, params, readOptions: options ?? { consistency: 'strong' } })
  }

  async call(method, params = {}) {
    if (this.closed) throw new RedDBError('CLOSED', 'connection is closed')
    if (this.sessionError) throw this.sessionError
    if (!this.transactionEndpoint && !this.sessionEndpoint && this.now() >= this.refreshAt) await this.refresh()
    const command = method === 'query' ? transactionCommand(params.sql ?? '') : null
    const options = params.readOptions
    if (options != null && (typeof options !== 'object' || !['strong', 'local', 'bounded_staleness'].includes(options.consistency)
      || options.consistency === 'bounded_staleness'
        && (!Number.isFinite(options.maxLagMs) || options.maxLagMs < 0))) {
      throw new RedDBError('CONSISTENCY_UNSUPPORTED', 'unsupported read consistency')
    }
    const read = READ_METHODS.has(method) || method === 'query' && options != null && isReplicaQuery(params.sql)
    const replicas = options?.consistency === 'strong' ? []
      : options?.consistency === 'bounded_staleness'
        ? this.replicas.filter((replica) => this.replicaLagMs.get(replica) <= options.maxLagMs)
        : this.replicas
    const address = this.transactionEndpoint ?? this.sessionEndpoint ?? (
      read && !this.forcePrimary && replicas.length
        ? replicas[this.nextReplica++ % replicas.length] : this.primary
    )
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
      return this.invoke(this.primary, method, params)
    }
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
    if (this.now() >= this.refreshAt) await this.refresh()
    const pinned = this.transactionEndpoint ?? this.sessionEndpoint
    const address = pinned ?? this.primary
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
