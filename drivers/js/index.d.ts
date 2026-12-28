/**
 * RedDB JavaScript driver — TypeScript definitions.
 *
 * Hand-written, kept in sync with src/index.js.
 */

export type AuthOptions =
  | { token: string }
  | { apiKey: string }
  | { username: string; password: string; loginUrl?: string }

/**
 * TLS / mTLS configuration for `redwire(s)://` connections.
 * `ca` / `cert` / `key` accept a filesystem path or a PEM string
 * starting with `-----BEGIN`.
 */
export interface TlsOptions {
  ca?: string | Uint8Array
  cert?: string | Uint8Array
  key?: string | Uint8Array
  servername?: string
  rejectUnauthorized?: boolean
}

export interface ConnectOptions {
  /** Override the path to the `red` binary (defaults to bundled). */
  binary?: string
  /** Rejected for embedded SDK connections; use @reddb-io/client remotely. */
  auth?: AuthOptions
  /** Reserved for remote clients; ignored by the embedded SDK. */
  tls?: TlsOptions
}

export interface QueryResult {
  statement: string
  affected: number
  columns: string[]
  rows: Array<Record<string, unknown>>
}

export type QueryParam =
  | bigint
  | null
  | boolean
  | number
  | string
  | Uint8Array
  | Date
  | Float32Array
  | Float64Array
  | number[]
  | Record<string, unknown>

export interface AskSource {
  urn: string
  payload: string
  review?: { span: string; sql: string; position: number; cut: boolean; limited: boolean }
}

export interface AskCitation {
  marker: number
  urn: string
}

export interface AskValidationItem {
  kind: string
  detail: string
}

export interface AskValidation {
  ok: boolean
  warnings: AskValidationItem[]
  errors: AskValidationItem[]
}

export interface AskExploratoryQuery {
  sql: string
  params: unknown[]
  purpose: string
}

export interface AskReasoningStep {
  sequence: number
  tool: string
  purpose: string
  arguments?: Record<string, unknown>
  phase?: 'explore' | 'final'
  sql?: string
  params?: unknown[]
  observation?: { rows: number; truncated: boolean }
  evidence?: 'answer_and_citations'
}

export interface AskReasoning {
  summary: string
  /** Effective plan budget after applying the server cap. */
  max_plan_steps?: number
  /** Includes retrieval refinements, tool calls, the final query and evidence reads. */
  executed_steps?: number
  evidence_policy: 'final_query_only' | 'final_query_and_review'
  review?: {
    engine: 'chat' | 'systemone'
    calls: number
    reads: number
    edits: number
    comparison_edits: number
    additional_sources: number
  }
  steps: AskReasoningStep[]
}

export interface AskQueryResult {
  answer: string
  /** Optional per-turn USD ceiling and cumulative estimate when BUDGET was used. */
  budget_usd?: number
  budget_used_usd?: number
  cache_hit: boolean
  citations: AskCitation[]
  completion_tokens: number
  cost_usd: number
  executed_query?: string
  exploratory_queries?: AskExploratoryQuery[]
  final_query?: string
  final_query_params?: unknown[]
  intent?: 'factual' | 'synthesis' | 'how_to'
  mode: 'strict' | 'lenient'
  model: string
  plan_summary?: string
  prompt_tokens: number
  provider: string
  reasoning?: AskReasoning
  retry_count: number
  sources_count?: number
  sources_flat: AskSource[]
  validation: AskValidation
}

export interface InsertResult {
  affected: number
  rid: string | number
  id: string | number
}

export interface BulkInsertResult {
  affected: number
  rids: Array<string | number>
  ids: Array<string | number>
}

export interface GetResult {
  entity: Record<string, unknown> | null
}

export interface DeleteResult {
  affected: number
  /** `affected > 0`. Present on `documents.delete` / `kv.delete` (spec §2.4). */
  deleted?: boolean
}

export interface CollectionMeta {
  name: string
  model: string
  capabilities: string[]
  [key: string]: unknown
}

export interface HealthResult {
  ok: boolean
  version: string
}

export interface VersionResult {
  version: string
  protocol: string
}

export type Role = 'read' | 'write' | 'admin'

export interface LoginResult {
  token: string
  username: string
  role: Role
  expires_at: number
}

export interface WhoamiResult {
  username: string
  role: Role
}

export interface CreateApiKeyResult {
  key: string
  role: Role
  created_at: number
}

export interface ChangePasswordResult {
  ok: true
}

export interface RevokeApiKeyResult {
  ok: true
}

export class RedDBError extends Error {
  readonly name: 'RedDBError'
  readonly code: string
  readonly data: unknown
  constructor(code: string, message: string, data?: unknown)
}

// ---------------------------------------------------------------------------
// Cache API
// ---------------------------------------------------------------------------

/** Options for cache.put(). Maps to Rust BlobCachePolicy fields. */
export interface CachePutOptions {
  /** Hard TTL in milliseconds. Omit for no time-based expiry. */
  ttl_ms?: number
  /** Tags for group invalidation via cache.invalidateTags(). */
  tags?: string[]
  /** Native hard-expiry and admission policy for remote HTTP cache entries. */
  policy?: {
    ttl_ms?: number
    expires_at_unix_ms?: number
    max_blob_bytes?: number
    l1_admission?: 'auto' | 'always' | 'never'
    priority?: number
    version?: number
  }
}

export interface CacheGetResult {
  /** Raw bytes of the cached value. null when not found. */
  value: Uint8Array | null
}

export type CacheExistsStatus = 'present' | 'absent' | 'maybe'

export interface CacheInvalidateResult {
  removed: number
}

/**
 * Access the native Blob Cache over an embedded session or the HTTP transport.
 * Namespaces used by a local database owner are separate from HTTP namespaces.
 */
export class CacheClient {
  scope(namespace: string): ScopedCacheClient
  /** Fetch a cached value. Returns Uint8Array on hit, null on miss. */
  get(namespace: string, key: string): Promise<Uint8Array | null>
  /** Store a value in the cache. */
  put(
    namespace: string,
    key: string,
    value: Uint8Array | string,
    opts?: CachePutOptions,
  ): Promise<void>
  /** Check whether a key exists. */
  exists(namespace: string, key: string): Promise<CacheExistsStatus>
  /** Remove a single entry. */
  invalidate(namespace: string, key: string): Promise<void>
  /** Remove all entries whose key starts with prefix. Returns count removed. */
  invalidatePrefix(namespace: string, prefix: string): Promise<number>
  /** Remove all entries tagged with any of the given tags. Returns count removed. */
  invalidateTags(namespace: string, tags: string[]): Promise<number>
  /** Remove entries through the caller-scoped POST /cache/ns/:namespace/flush endpoint. */
  flushNamespace(namespace: string): Promise<void>
}

export class ScopedCacheClient {
  readonly namespace: string
  get(key: string): Promise<Uint8Array | null>
  put(key: string, value: Uint8Array | string, opts?: CachePutOptions): Promise<void>
  exists(key: string): Promise<CacheExistsStatus>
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

export class KvClient {
  put(
    key: string,
    value: unknown,
    options?: { collection?: string; expireMs?: number; tags?: string[] },
  ): Promise<QueryResult>
  /** Spec-canonical alias for `put` (spec §5.1 `kv.set`). */
  set(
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
  watch(
    key: string,
    options?: { collection?: string; sinceLsn?: number; limit?: number },
  ): AsyncIterable<KvWatchEvent>
  watchPrefix(
    prefix: string,
    options?: { collection?: string; sinceLsn?: number; limit?: number },
  ): AsyncIterable<KvWatchEvent>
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
  /** Idempotent CREATE QUEUE IF NOT EXISTS (spec §6.1). */
  create(queue: string): Promise<QueryResult>
  push(
    queue: string,
    value: unknown,
    options?: { priority?: number; key?: string; dedup?: string; delay?: string; at?: number },
  ): Promise<QueryResult>
  pop(queue: string, count?: number): Promise<unknown[]>
  peek(queue: string, count?: number): Promise<unknown[]>
  len(queue: string): Promise<number>
  purge(queue: string): Promise<QueryResult>
  /**
   * Live `QUEUE READ … WAIT <ms>` helper (PRD #718 / #725). Blocks
   * until a message is available, the wait budget elapses, or the
   * server cancels. Timeout returns an empty array — same shape as
   * an empty pop, never throws. `waitMs` is required; there is no
   * infinite-wait default.
   */
  readWait(
    queue: string,
    consumer: string,
    options: { waitMs: number; group?: string; count?: number },
  ): Promise<unknown[]>
  readWaitEntries(
    queue: string,
    consumer: string,
    options: { waitMs: number; group?: string; count?: number },
  ): Promise<QueueMessage[]>
}

export interface QueueMessage {
  message_id?: string
  delivery_id: string
  payload: unknown
  consumer?: string
  delivery_count?: number
  [key: string]: unknown
}

export interface QueueConsumerOptions {
  consumer: string
  group?: string
  waitMs?: number
  retryDelay?: string
  concurrency?: number
  receiveBackoff?: QueueReceiveBackoffOptions
  leaseHeartbeatMs?: number
  /** Cooperative timeout: aborts `context.signal`, then waits for the handler to settle before NACK. */
  handlerTimeoutMs?: number
  handleMessage(message: QueueMessage, context: QueueConsumerContext): void | Promise<void>
  onError?(error: unknown, message: QueueMessage | null): void | Promise<void>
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

export type QueueConsumerState = 'idle' | 'running' | 'paused' | 'stopping' | 'stopped' | 'failed'

export interface QueueConsumerStatus {
  readonly state: QueueConsumerState
  readonly isRunning: boolean
  readonly isPaused: boolean
  readonly inFlight: number
  readonly concurrency: number
}

export class ScopedQueueClient {
  readonly name: string
  create(): Promise<QueryResult>
  push(value: unknown, options?: { priority?: number; key?: string; dedup?: string; delay?: string; at?: number }): Promise<QueryResult>
  pop(count?: number): Promise<unknown[]>
  peek(count?: number): Promise<unknown[]>
  len(): Promise<number>
  purge(): Promise<QueryResult>
  readWait(consumer: string, options: { waitMs: number; group?: string; count?: number }): Promise<unknown[]>
  readWaitEntries(consumer: string, options: { waitMs: number; group?: string; count?: number }): Promise<QueueMessage[]>
  ack(deliveryId: string): Promise<QueryResult>
  nack(deliveryId: string, options?: { delay?: string }): Promise<QueryResult>
  /** Refreshes the delivery visibility deadline using the queue's current lock policy. */
  extend(deliveryId: string): Promise<QueryResult>
  consumer(options: QueueConsumerOptions): QueueConsumer
}

export class QueueConsumer {
  readonly status: QueueConsumerStatus
  start(): this
  stop(): Promise<void>
  /** Request graceful stop without awaiting completion; safe inside the handler. */
  requestStop(): this
  pause(): this
  resume(): this
  finished(): Promise<void>
}

/**
 * Spec §7 transaction client returned by `db.tx()`. Imperative
 * `begin`/`commit`/`rollback` each resolve to a `QueryResult`; `run` is the
 * callback form (commit on success, rollback + re-throw on failure). Nested
 * `run` rejects with `INVALID_ARGUMENT`.
 */
export class TxClient {
  begin(): Promise<QueryResult>
  commit(): Promise<QueryResult>
  rollback(): Promise<QueryResult>
  run<T>(callback: (tx: RedDBTransaction) => T | Promise<T>): Promise<T>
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

export interface TimeSeriesSample {
  metric: string
  value: number
  tags?: Record<string, string>
  timestamp: number | bigint
}

export interface TimeSeriesPoint {
  metric: string
  value: number
  tags: Record<string, unknown>
  timestamp: bigint
}

export interface TimeSeriesFilter {
  metric?: string
  tags?: Record<string, string>
}

export interface TimeSeriesRange extends TimeSeriesFilter {
  from: number | bigint
  to: number | bigint
}

export class TimeSeriesClient {
  constructor(db: RedDB)
  write(collection: string, samples: readonly TimeSeriesSample[]): Promise<{ affected: number }>
  range(collection: string, options: TimeSeriesRange & { limit?: number }): Promise<TimeSeriesPoint[]>
  latest(
    collection: string,
    options?: (TimeSeriesFilter & { from?: never; to?: never }) | TimeSeriesRange,
  ): Promise<TimeSeriesPoint | null>
  stream(
    collection: string,
    options: TimeSeriesRange & { batchSize?: number },
  ): AsyncGenerator<TimeSeriesPoint, void>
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

export interface RedDBTransaction {
  query(sql: `ASK ${string}`): Promise<AskQueryResult>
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

export class RedDB {
  /** Underlying transport label. connect() returns 'embedded'. */
  readonly transport: string | null
  /** SDK Helper Spec version this driver implements (spec §14). */
  readonly helperSpecVersion: string
  readonly cache: CacheClient & ((namespace: string) => ScopedCacheClient)
  readonly queue: QueueClient & ((queue: string) => ScopedQueueClient)
  /** Spec-canonical plural alias for `queue` (spec §6). */
  readonly queues: QueueClient & ((queue: string) => ScopedQueueClient)
  readonly documents: DocumentClient
  readonly timeseries: TimeSeriesClient
  readonly kv: KvClient & ((collection?: string) => KvClient)
  readonly config: (collection?: string) => ConfigClient
  readonly vault: (collection?: string) => VaultClient
  readonly secrets: (collection: string) => VaultClient

  query(sql: `ASK ${string}`): Promise<AskQueryResult>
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
  /** Spec §7 transaction handle: imperative begin/commit/rollback + run(). */
  tx(): TxClient
  exists(collection: string): Promise<boolean>
  list(): Promise<CollectionMeta[]>
  /**
   * Caller-typed collection handle. Supply `T`; the SDK does not
   * generate or validate row types at runtime.
   */
  from<T extends Record<string, unknown> = Record<string, unknown>>(
    collection: string,
  ): TypedQueryBuilder<T>
  get(collection: string, id: string | number): Promise<GetResult>
  delete(collection: string, id: string | number): Promise<DeleteResult>
  health(): Promise<HealthResult>
  version(): Promise<VersionResult>

  // Auth surface is not available through embedded SDK connections.
  // Use @reddb-io/client for remote authenticated servers.
  login(username: string, password: string): Promise<LoginResult>
  whoami(): Promise<WhoamiResult>
  changePassword(currentPassword: string, newPassword: string): Promise<ChangePasswordResult>
  createApiKey(opts?: { username?: string; role?: Role }): Promise<CreateApiKeyResult>
  revokeApiKey(key: string): Promise<RevokeApiKeyResult>

  close(): Promise<void>
}

/**
 * Connect to a RedDB instance.
 *
 * Accepted URI schemes:
 *   - `memory://`              — ephemeral RAM-backed database
 *   - `tmp://`                 — ephemeral file-backed database
 *   - `file:///absolute/path`  — embedded, persisted to disk
 *
 * Remote URI schemes throw `EMBEDDED_ONLY`; use @reddb-io/client.
 */
export function connect(uri: string, options?: ConnectOptions): Promise<RedDB>

export const EMBEDDED_ONLY_MESSAGE: string

/** SDK Helper Spec version implemented by this driver (spec §14). */
export const HELPER_SPEC_VERSION: string

/**
 * Translate a connection URI + (optional) auth into argv for
 * `red rpc --stdio`. Remote URI schemes throw `EMBEDDED_ONLY`.
 */
export function uriToArgs(
  uri: string,
  auth?: { kind: 'token'; token: string } | null,
): string[]

/**
 * Parsed `red://` (or legacy) URI. Returned by `parseUri`.
 */
export interface ParsedUri {
  kind: 'embedded' | 'http' | 'https' | 'red' | 'reds' | 'grpc' | 'grpcs' | 'pg'
  host?: string
  port?: number
  path?: string
  username?: string
  password?: string
  token?: string
  apiKey?: string
  loginUrl?: string
  params?: URLSearchParams
  originalUri: string
}

/** Parse any URI (red://, memory://, tmp://, file://, grpc://, http(s)://) into a normalised shape. */
export function parseUri(uri: string): ParsedUri

/** Derive the HTTP `/auth/login` URL from a parsed URI. */
export function deriveLoginUrl(parsed: ParsedUri): string

// ---------------------------------------------------------------
// RedWire native TCP transport (drivers/js/src/redwire.js)
// ---------------------------------------------------------------

/** RedWire frame kinds. Numeric values are the wire-stable spec. */
export const MessageKind: Readonly<{
  Query: 0x01
  Result: 0x02
  Error: 0x03
  BulkInsert: 0x04
  BulkOk: 0x05
  Hello: 0x10
  HelloAck: 0x11
  AuthRequest: 0x12
  AuthResponse: 0x13
  AuthOk: 0x14
  AuthFail: 0x15
  Bye: 0x16
  Ping: 0x17
  Pong: 0x18
}>

export type RedWireAuth =
  | { kind: 'anonymous' }
  | { kind: 'bearer'; token: string }

export interface RedWireConnectOptions {
  host: string
  port: number
  auth?: RedWireAuth
  clientName?: string
  /** When set, wraps the socket in TLS (mTLS via cert + key). */
  tls?: TlsOptions
}

/**
 * Open a RedWire connection. Speaks the binary protocol directly via
 * a TCP socket — no spawn, no fetch. Returned client matches the
 * `RpcClient` / `HttpRpcClient` surface so it slots into the
 * existing `RedDB` class.
 */
export function connectRedwire(opts: RedWireConnectOptions): Promise<RedWireClient>

export class RedWireClient {
  /**
   * Generic RPC entry. Routes:
   *  - 'query' → Query frame (SQL string)
   *  - 'insert' → BulkInsert frame, single-row shape
   *  - 'bulk_insert' → BulkInsert frame, array shape
   *  - 'health' / 'version' → Ping frame
   */
  call(method: string, params?: Record<string, unknown>): Promise<unknown>
  close(): Promise<void>
}
