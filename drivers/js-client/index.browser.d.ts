/**
 * @reddb-io/client — TypeScript definitions for the **browser** entrypoint
 * (`src/index.browser.js`). Hand-written, kept in sync with the Node stub
 * `index.d.ts`.
 *
 * The browser surface is identical to Node's, with two deliberate differences:
 *
 *   - It declares **no `node:stream` dependency**: the streaming row wrappers
 *     `RowReadable` / `RowWritable` are described by their public surface
 *     (`AsyncIterable<Row>`, `cancel()`, `completion()`) rather than by
 *     extending Node's `Readable` / `Writable`, so browser type-checking never
 *     pulls in `@types/node`.
 *   - It omits `splitNdjson()` (a `node:stream` `Transform`), which has no
 *     browser counterpart.
 *
 * `connect()` reaches `http(s)://`, `ws(s)://`, and `red+ws(s)://`
 * (RedWire-over-binary-WebSocket, #937) from a browser; `grpc(s)://`,
 * `red(s)://`, and `pg`
 * throw `RedDBError` with code `'BROWSER_TRANSPORT_UNSUPPORTED'`, and
 * embedded URIs throw `EmbeddedNotSupported`.
 */

export type AuthOptions =
  | { token: string }
  | { apiKey: string }
  | { username: string; password: string; loginUrl?: string }

export type ConnectionMode = 'read-write' | 'read-only'
export type RoutingMode = 'auto' | 'direct' | 'single-endpoint'

export interface ConnectOptions {
  /** Optional WebSocket constructor override. */
  WebSocketImpl?: typeof globalThis.WebSocket
  /** Authentication credentials for the HTTP transport. */
  auth?: AuthOptions
  /** Connection access mode (`'read-only'` defaults `allowPrimaryFallback` to `false`). */
  mode?: ConnectionMode
  /** Topology routing mode (`'auto'`, `'direct'`, or `'single-endpoint'`). */
  routing?: RoutingMode
  /** Maximum acceptable replica lag in milliseconds for bounded-staleness reads. */
  maxLagMs?: number
  /** Allow read-only connections to fall back to the primary when no replica is eligible. */
  allowPrimaryFallback?: boolean
  /** Optional HTTP(S) seed URL for sharded `/cluster/topology` discovery. */
  clusterHttpSeed?: string
}

export interface QueryResult {
  statement: string
  affected: number
  columns: string[]
  rows: Array<Record<string, unknown>>
  /** Present when the server reports it. */
  ok?: boolean
  /** Causal-consistency token returned by a write; pass it to a later read. */
  bookmark?: string
  /** Execution statistics, when the server reports them. */
  stats?: Record<string, unknown>
}

export type QueryParam =
  | null
  | boolean
  | number
  | bigint
  | string
  | Uint8Array
  | Date
  | Float32Array
  | Float64Array
  | number[]
  | Record<string, unknown>

export interface InsertResult { affected: number; rid: string | number; id: string | number }
export interface BulkInsertResult {
  affected: number
  rids: Array<string | number>
  ids: Array<string | number>
}
export interface GetResult { entity: Record<string, unknown> | null }
export interface DeleteResult { affected: number }
export interface CollectionMeta {
  name: string
  model: string
  capabilities: string[]
  [key: string]: unknown
}
export interface HealthResult { ok: boolean; version: string }
export interface VersionResult { version: string; protocol: string }

export type Role = 'read' | 'write' | 'admin'

export interface LoginResult {
  token: string
  username: string
  role: Role
  expires_at: number
}

export interface WhoamiResult { username: string; role: Role }
export interface CreateApiKeyResult { key: string; role: Role; created_at: number }
export interface ChangePasswordResult { ok: true }
export interface RevokeApiKeyResult { ok: true }

export class RedDBError extends Error {
  readonly name: 'RedDBError' | 'EmbeddedNotSupported'
  readonly code: string
  readonly data: unknown
  /** HTTP status of a failed `login()` (e.g. `401`, `429`). */
  readonly status?: number
  /**
   * Set when `login()` was rate limited (`code: 'AUTH_LOGIN_RATE_LIMITED'`,
   * `status: 429`): milliseconds to wait before logging in again, from the
   * `Retry-After` header (clamped to 1 s..300 s, 5 s when absent).
   */
  readonly retryAfterMs?: number
  constructor(code: string, message: string, data?: unknown)
}

// ---------------------------------------------------------------------------
// Cache API
// ---------------------------------------------------------------------------

export interface CachePutOptions {
  ttl_ms?: number
  tags?: string[]
  policy?: {
    ttl_ms?: number
    expires_at_unix_ms?: number
    max_blob_bytes?: number
    l1_admission?: 'auto' | 'always' | 'never'
    priority?: number
    version?: number
  }
}

export type CacheExistsStatus = 'present' | 'absent' | 'maybe'

export interface CacheEntryResult {
  key: string
  value: Uint8Array | null
  size_bytes: number | null
  ttl_ms: number | null
  expires_at_unix_ms: number | null
  version: number | null
  stale: boolean
}

export interface CacheHitResult extends CacheEntryResult {
  value: Uint8Array
  size_bytes: number
}

export interface CachePutEntry extends CachePutOptions {
  key: string
  value: Uint8Array | string
}

export class CacheClient {
  scope(namespace: string): ScopedCacheClient
  get(namespace: string, key: string): Promise<Uint8Array | null>
  getEntry(namespace: string, key: string): Promise<CacheHitResult | null>
  getMany(namespace: string, keys: string[]): Promise<CacheEntryResult[]>
  put(
    namespace: string,
    key: string,
    value: Uint8Array | string,
    opts?: CachePutOptions,
  ): Promise<void>
  putMany(namespace: string, entries: CachePutEntry[]): Promise<number>
  exists(namespace: string, key: string): Promise<CacheExistsStatus>
  expire(namespace: string, key: string, ttl_ms: number): Promise<boolean>
  expireAt(namespace: string, key: string, expires_at_unix_ms: number): Promise<boolean>
  persist(namespace: string, key: string): Promise<boolean>
  invalidate(namespace: string, key: string): Promise<void>
  invalidatePrefix(namespace: string, prefix: string): Promise<number>
  invalidateTags(namespace: string, tags: string[]): Promise<number>
  flushNamespace(namespace: string): Promise<void>
}

export class ScopedCacheClient {
  readonly namespace: string
  get(key: string): Promise<Uint8Array | null>
  getEntry(key: string): Promise<CacheHitResult | null>
  getMany(keys: string[]): Promise<CacheEntryResult[]>
  put(key: string, value: Uint8Array | string, options?: CachePutOptions): Promise<void>
  putMany(entries: CachePutEntry[]): Promise<number>
  exists(key: string): Promise<'present' | 'absent' | 'maybe'>
  expire(key: string, ttlMs: number): Promise<boolean>
  expireAt(key: string, expiresAtUnixMs: number): Promise<boolean>
  persist(key: string): Promise<boolean>
  invalidate(key: string): Promise<void>
  invalidatePrefix(prefix: string): Promise<number>
  invalidateTags(tags: string[]): Promise<number>
  flush(): Promise<void>
}

export interface KvWatchEvent {
  key: string
  op: 'insert' | 'update' | 'delete'
  before: unknown
  after: unknown
  lsn: number
  committed_at: number
  dropped_event_count: number
}

export interface KvWatchOptions {
  collection?: string
  sinceLsn?: number | bigint
  limit?: number
  onCursor?: (nextLsn: bigint) => void | Promise<void>
}

export class KvClient {
  put(
    key: string,
    value: unknown,
    options?: { collection?: string; expireMs?: number; tags?: string[] },
  ): Promise<QueryResult>
  /** Atomically add a positive integer and return the updated counter. TTL is in milliseconds. */
  incr(key: string, options?: { collection?: string; by?: number; expireMs?: number }): Promise<number | bigint>
  get(key: string, options?: { collection?: string }): Promise<unknown | null>
  getMany(keys: string[], options?: { collection?: string }): Promise<Array<unknown | null>>
  exists(key: string, options?: { collection?: string }): Promise<{ exists: boolean }>
  delete(key: string, options?: { collection?: string }): Promise<DeleteResult>
  list(options?: { collection?: string; prefix?: string; limit?: number }): Promise<{
    items: Array<{ key: string; value: unknown }>
  }>
  invalidateTags(tags: string[], options?: { collection?: string }): Promise<number>
  watch(key: string, options?: KvWatchOptions): AsyncIterable<KvWatchEvent>
  watchPrefix(prefix: string, options?: KvWatchOptions): AsyncIterable<KvWatchEvent>
}

export interface DocumentInsertResult<T extends Record<string, unknown> = Record<string, unknown>> {
  affected: number
  rid: string | number
  item: T & { rid: string | number }
}

export class DocumentClient {
  insert<T extends Record<string, unknown> = Record<string, unknown>>(
    collection: string,
    document: Record<string, unknown>,
  ): Promise<DocumentInsertResult<T>>
  get<T extends Record<string, unknown> = Record<string, unknown>>(
    collection: string,
    rid: string | number,
  ): Promise<T & { rid: string | number }>
  list<T extends Record<string, unknown> = Record<string, unknown>>(
    collection: string,
    options?: { filter?: string; orderBy?: string; order_by?: string; limit?: number },
  ): Promise<{ items: Array<T & { rid: string | number }> }>
  patch<T extends Record<string, unknown> = Record<string, unknown>>(
    collection: string,
    rid: string | number,
    patch: Record<string, unknown>,
  ): Promise<T & { rid: string | number }>
  delete(collection: string, rid: string | number): Promise<DeleteResult>
}

export class QueueClient {
  scope(queue: string): ScopedQueueClient
  push(
    queue: string,
    value: unknown,
    options?: { priority?: number; key?: string; dedup?: string; delay?: string; at?: number },
  ): Promise<QueryResult>
  pop(queue: string, count?: number): Promise<unknown[]>
  peek(queue: string, count?: number): Promise<unknown[]>
  len(queue: string): Promise<number>
  purge(queue: string): Promise<QueryResult>
  readWait(
    queue: string,
    consumer: string,
    options: { waitMs: number; group?: string; count?: number },
  ): Promise<unknown[]>
  /** Like readWait(), but preserves delivery_id and the complete delivery metadata. */
  readWaitEntries<T = unknown>(
    queue: string,
    consumer: string,
    options: { waitMs: number; group?: string; count?: number },
  ): Promise<Array<QueueWaitEntry<T>>>
}

export class ScopedQueueClient {
  readonly name: string
  push(
    value: unknown,
    options?: { priority?: number; key?: string; dedup?: string; delay?: string; at?: number },
  ): Promise<QueryResult>
  pop(count?: number): Promise<unknown[]>
  peek(count?: number): Promise<unknown[]>
  len(): Promise<number>
  purge(): Promise<QueryResult>
  readWait<T = unknown>(
    consumer: string,
    options: { waitMs: number; group?: string; count?: number },
  ): Promise<T[]>
  readWaitEntries<T = unknown>(
    consumer: string,
    options: { waitMs: number; group?: string; count?: number },
  ): Promise<Array<QueueWaitEntry<T>>>
  ack(deliveryId: string | number): Promise<QueryResult>
  nack(deliveryId: string | number, options?: { delay?: string }): Promise<QueryResult>
  /** Refreshes the delivery visibility deadline using the queue's current lock policy. */
  extend(deliveryId: string | number): Promise<QueryResult>
  consumer<T = unknown>(options: QueueConsumerOptions<T>): QueueConsumer<T>
}

export interface QueueReceiveBackoffOptions {
  initialMs?: number
  maxMs?: number
  multiplier?: number
  jitter?: boolean
}

export interface QueueConsumerContext {
  readonly signal: AbortSignal
  readonly deliveryId: string
  extendLease(): Promise<QueryResult>
}

export interface QueueConsumerOptions<T = unknown> {
  consumer: string
  group?: string
  waitMs?: number
  retryDelay?: string
  concurrency?: number
  receiveBackoff?: QueueReceiveBackoffOptions
  leaseHeartbeatMs?: number
  /** Cooperative timeout: aborts `context.signal`, then waits for the handler to settle before NACK. */
  handlerTimeoutMs?: number
  handleMessage(message: QueueWaitEntry<T>, context: QueueConsumerContext): void | Promise<void>
  onError?(error: unknown, message: QueueWaitEntry<T> | null): void | Promise<void>
}

export type QueueConsumerState = 'idle' | 'running' | 'paused' | 'stopping' | 'stopped' | 'failed'

export interface QueueConsumerStatus {
  readonly state: QueueConsumerState
  readonly isRunning: boolean
  readonly isPaused: boolean
  readonly inFlight: number
  readonly concurrency: number
}

export class QueueConsumer<T = unknown> {
  constructor(queue: ScopedQueueClient, options: QueueConsumerOptions<T>)
  readonly status: QueueConsumerStatus
  start(): this
  stop(): Promise<void>
  /** Request graceful stop without awaiting completion; safe inside the handler. */
  requestStop(): this
  pause(): this
  resume(): this
  finished(): Promise<void>
}

export interface QueueWaitEntry<T = unknown> {
  message_id: string | number
  delivery_id: string | number
  payload: T
  consumer: string
  delivery_count: number
  [key: string]: unknown
}

/**
 * Caller-typed SELECT builder. RedDB does not infer `T`; provide it
 * explicitly with `db.from<T>('collection')`.
 */
export class TypedQueryBuilder<T extends Record<string, unknown> = Record<string, unknown>> {
  select(): TypedQueryBuilder<T>
  select(column: '*'): TypedQueryBuilder<T>
  select<K extends keyof T & string>(...columns: K[]): TypedQueryBuilder<Pick<T, K>>
  select<K extends keyof T & string>(columns: K[]): TypedQueryBuilder<Pick<T, K>>
  where(condition: string, params: QueryParam[]): TypedQueryBuilder<T>
  where(condition: string, ...params: QueryParam[]): TypedQueryBuilder<T>
  run(): Promise<T[]>
}

// ---------------------------------------------------------------------------
// Streaming API (PRD #759 / S11) — Web-streams variant
// ---------------------------------------------------------------------------

export type Row = Record<string, unknown>

export interface StreamDescriptor {
  result_kind?: string
  columns?: Array<{ name: string; type?: string; nullable?: boolean }>
  schema_fingerprint?: string
  [key: string]: unknown
}

export interface StreamCursor {
  token: string
  snapshot_lsn?: number
  ttl_ms?: number
  expires_at_ms?: number
  resumable?: boolean
}

export interface StreamEndEnvelope {
  row_count?: number
  committed_rid?: number
  chunk_count?: number
  lease_handle?: string
  snapshot_lsn?: number
  [key: string]: unknown
}

export interface StreamOptions {
  /** Abort the stream when this signal fires. */
  signal?: AbortSignal
  /** Resume a prior stream from an opaque cursor token (HTTP only). */
  cursor?: string
}

export interface InputStreamOptions {
  signal?: AbortSignal
  /** Ingest column set; inferred from the first row's keys when omitted. */
  columns?: string[]
}

/**
 * A streaming read backed by a Web `ReadableStream`. Conforms to
 * `AsyncIterable<Row>` — `for await (const row of stream)` yields rows as they
 * arrive. `'descriptor'` / `'cursor'` events fire when the transport surfaces
 * them. Unlike the Node entry, this does **not** extend `node:stream`'s
 * `Readable`.
 */
export class RowReadable implements AsyncIterable<Row> {
  /** Schema descriptor (HTTP NDJSON) once seen, else null. */
  readonly descriptor: StreamDescriptor | null
  /** Resumable cursor control frame once seen, else null. */
  readonly cursor: StreamCursor | null
  /** Terminal `end` envelope once the stream completes, else null. */
  readonly endInfo: StreamEndEnvelope | null
  /** Subscribe to `'descriptor'` / `'cursor'` / `'error'` / `'end'` events. */
  on(event: string, listener: (...args: unknown[]) => void): this
  once(event: string, listener: (...args: unknown[]) => void): this
  off(event: string, listener: (...args: unknown[]) => void): this
  /** Terminate the stream; rejects pending iterations with a cancellation error. */
  cancel(reason?: string): Promise<void>
  [Symbol.asyncIterator](): AsyncIterableIterator<Row>
}

/**
 * A streaming write backed by a Web `WritableStream`. `write(row)` pushes a
 * row (backpressure flows through the returned promise); `end()` signals
 * end-of-stream and the server's terminal envelope resolves `.completion()`.
 * Unlike the Node entry, this does **not** extend `node:stream`'s `Writable`.
 */
export class RowWritable {
  /** Terminal `end` envelope once the write completes, else null. */
  readonly endInfo: StreamEndEnvelope | null
  /** Push a row; the returned promise resolves when backpressure clears. */
  write(row: Row): Promise<void>
  /** Signal end-of-stream. */
  end(): Promise<void>
  /** Resolves with the server's terminal envelope; rejects on error/cancel. */
  completion(): Promise<StreamEndEnvelope>
  /** Abandon the ingest; rejects `.completion()` with a cancellation error. */
  cancel(reason?: string): Promise<void>
}

/**
 * A streaming-capable collection/table handle. `query()` is a one-shot
 * Promise; `stream()` / `inputStream()` are the streaming surfaces.
 */
export class Collection {
  readonly name: string
  query(sql: string): Promise<QueryResult>
  query(sql: string, params: QueryParam[]): Promise<QueryResult>
  query(sql: string, ...params: QueryParam[]): Promise<QueryResult>
  stream(sql: string, opts?: StreamOptions): RowReadable
  inputStream(opts?: InputStreamOptions): RowWritable
}

export class ConfigClient {
  put(
    key: string,
    value: unknown,
    options?: {
      collection?: string
      tags?: string[]
      secretRef?: { collection: string; key: string }
    },
  ): Promise<QueryResult>
  get(key: string, options?: { collection?: string }): Promise<QueryResult>
  resolve(key: string, options?: { collection?: string }): Promise<QueryResult>
}

export class VaultClient {
  put(
    key: string,
    value: unknown,
    options?: { collection?: string; tags?: string[] },
  ): Promise<QueryResult>
  get(key: string, options?: { collection?: string }): Promise<QueryResult>
  reveal(key: string, options?: { collection?: string }): Promise<QueryResult>
  unseal(key: string, options?: { collection?: string }): Promise<QueryResult>
}

/**
 * Specialised error thrown when an embedded URI is passed to the
 * thin client. Always has `code === 'EmbeddedNotSupported'`. Use
 * `@reddb-io/sdk` instead for in-memory or file-backed engines.
 */
export class EmbeddedNotSupported extends RedDBError {
  readonly name: 'EmbeddedNotSupported'
  readonly code: 'EmbeddedNotSupported'
  readonly uri: string
  constructor(uri: string)
}

export const EMBEDDED_REJECTION_MESSAGE: string

/** Returns true when `uri` selects the embedded engine. */
export function isEmbeddedUri(uri: string): boolean

export interface RedDBTransaction {
  query(sql: string): Promise<QueryResult>
  query(sql: string, params: QueryParam[]): Promise<QueryResult>
  query(sql: string, ...params: QueryParam[]): Promise<QueryResult>
  execute(sql: string): Promise<QueryResult>
  execute(sql: string, params: QueryParam[]): Promise<QueryResult>
  execute(sql: string, ...params: QueryParam[]): Promise<QueryResult>
  insert(collection: string, payload: Record<string, unknown>): Promise<InsertResult>
  bulkInsert(
    collection: string,
    payloads: Array<Record<string, unknown>>,
  ): Promise<BulkInsertResult>
  transaction<T>(
    callback: (tx: RedDBTransaction) => T | Promise<T>,
  ): Promise<T>
}

export type ReadOptions = { consistency: 'strong' | 'local' }
  | { consistency: 'bounded_staleness'; maxLagMs: number }

export class RedDB {
  readonly connectionMode: ConnectionMode
  readonly effectiveRoutingMode: 'direct' | 'single-endpoint'
  queryWithOptions(sql: string, options: ReadOptions, params: QueryParam[]): Promise<QueryResult>
  queryWithOptions(sql: string, options: ReadOptions, ...params: QueryParam[]): Promise<QueryResult>
  queryForKey(collection: string, shardKey: string | Uint8Array, sql: string, params: QueryParam[]): Promise<QueryResult>
  queryForKey(collection: string, shardKey: string | Uint8Array, sql: string, ...params: QueryParam[]): Promise<QueryResult>
  readonly cache: CacheClient & ((namespace: string) => ScopedCacheClient)
  readonly queue: QueueClient & ((queue: string) => ScopedQueueClient)
  readonly queues: QueueClient & ((queue: string) => ScopedQueueClient)
  readonly documents: DocumentClient
  readonly kv: KvClient & ((collection: string) => KvClient)
  readonly config: (collection?: string) => ConfigClient
  readonly vault: (collection?: string) => VaultClient
  readonly secrets: (collection: string) => VaultClient

  query(sql: string): Promise<QueryResult>
  query(sql: string, params: QueryParam[]): Promise<QueryResult>
  query(sql: string, ...params: QueryParam[]): Promise<QueryResult>
  execute(sql: string): Promise<QueryResult>
  execute(sql: string, params: QueryParam[]): Promise<QueryResult>
  execute(sql: string, ...params: QueryParam[]): Promise<QueryResult>
  insert(collection: string, payload: Record<string, unknown>): Promise<InsertResult>
  bulkInsert(
    collection: string,
    payloads: Array<Record<string, unknown>>,
  ): Promise<BulkInsertResult>
  transaction<T>(
    callback: (tx: RedDBTransaction) => T | Promise<T>,
  ): Promise<T>
  exists(collection: string): Promise<boolean>
  list(): Promise<CollectionMeta[]>
  /**
   * Caller-typed collection handle. Supply `T`; the SDK does not
   * generate or validate row types at runtime.
   */
  from<T extends Record<string, unknown> = Record<string, unknown>>(
    collection: string,
  ): TypedQueryBuilder<T>
  /** Streaming-capable handle for a collection/table (PRD #759 S11). */
  collection(name: string): Collection
  /** Stream a read-only SELECT as an `AsyncIterable<Row>` over HTTP NDJSON. */
  stream(sql: string, opts?: StreamOptions): RowReadable
  /**
   * Open a streaming write into `target`; `.completion()` resolves with
   * the server's terminal envelope.
   */
  inputStream(target: string, opts?: InputStreamOptions): RowWritable
  get(collection: string, id: string | number): Promise<GetResult>
  delete(collection: string, id: string | number): Promise<DeleteResult>
  health(): Promise<HealthResult>
  version(): Promise<VersionResult>

  login(username: string, password: string): Promise<LoginResult>
  whoami(): Promise<WhoamiResult>
  changePassword(currentPassword: string, newPassword: string): Promise<ChangePasswordResult>
  createApiKey(opts?: { username?: string; role?: Role }): Promise<CreateApiKeyResult>
  revokeApiKey(key: string): Promise<RevokeApiKeyResult>

  close(): Promise<void>
}

/**
 * Connect to a remote RedDB instance from a browser.
 *
 * `http://host:port`, `https://host:port`, `ws(s)://host:port`, and
 * `red+ws(s)://host:port` (RedWire-over-binary-WebSocket, #937) are reachable from a browser
 * sandbox. `grpc(s)://`, `red(s)://`, and `pg` throw `RedDBError` with code
 * `'BROWSER_TRANSPORT_UNSUPPORTED'`. Embedded URIs (`memory://`, `memory:`,
 * `file:///path`, `red:///`, `red://:memory[:]`) throw `EmbeddedNotSupported`.
 */
export function connect(uri: string, options?: ConnectOptions): Promise<RedDB>

/**
 * Exchange username + password for a bearer token via /auth/login.
 * HTTP 429 throws `RedDBError` with `code: 'AUTH_LOGIN_RATE_LIMITED'`,
 * `status: 429` and `retryAfterMs`; do not log in again before it elapses.
 */
export function login(
  loginUrl: string,
  credentials: { username: string; password: string },
  options?: { fetch?: typeof fetch; signal?: AbortSignal; now?: () => number },
): Promise<LoginResult>

export interface ParsedUri {
  kind: 'embedded' | 'http' | 'https' | 'red' | 'reds' | 'redws' | 'redwss' | 'grpc' | 'grpcs' | 'pg'
  host?: string
  port?: number
  tls?: boolean
  path?: string
  username?: string
  password?: string
  token?: string
  apiKey?: string
  loginUrl?: string
  params?: URLSearchParams
  originalUri: string
}

export function parseUri(uri: string, tls?: boolean): ParsedUri
export function deriveLoginUrl(parsed: ParsedUri): string

export const HASH_SLOT_COUNT: 16384
export const HASH_SLOT_GOLDEN_VECTORS: ReadonlyArray<readonly [Uint8Array, number]>
export function blake3(input: Uint8Array | string): Uint8Array
export function hashShardKeyToSlot(shardKey: Uint8Array | string): number
export function hashShardKeyToRangeKey(shardKey: Uint8Array | string): Uint8Array
