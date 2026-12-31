export type AuthOptions =
  | { token: string }
  | { apiKey: string }
  | { username: string; password: string; loginUrl?: string }
export interface TlsOptions {
  ca?: string | Uint8Array
  cert?: string | Uint8Array
  key?: string | Uint8Array
  servername?: string
  rejectUnauthorized?: boolean
}
export interface ConnectOptions {
  binary?: string
  auth?: AuthOptions
  tls?: TlsOptions
}
export interface QueryResult {
  statement: string
  affected: number
  columns: string[]
  rows: Array<Record<string, unknown>>
}
export interface RunResult {
  changes: number
  affected: number
}
export class PreparedStatement<TRow = Record<string, unknown>> {
  readonly closed: boolean
  execute(): Promise<QueryResult>
  execute(params: QueryParam[]): Promise<QueryResult>
  execute(...params: QueryParam[]): Promise<QueryResult>
  executeSync(): QueryResult
  executeSync(params: QueryParam[]): QueryResult
  executeSync(...params: QueryParam[]): QueryResult
  all(): Promise<TRow[]>
  all(params: QueryParam[]): Promise<TRow[]>
  all(...params: QueryParam[]): Promise<TRow[]>
  allSync(): TRow[]
  allSync(params: QueryParam[]): TRow[]
  allSync(...params: QueryParam[]): TRow[]
  get(): Promise<TRow | undefined>
  get(params: QueryParam[]): Promise<TRow | undefined>
  get(...params: QueryParam[]): Promise<TRow | undefined>
  getSync(): TRow | undefined
  getSync(params: QueryParam[]): TRow | undefined
  getSync(...params: QueryParam[]): TRow | undefined
  run(): Promise<RunResult>
  run(params: QueryParam[]): Promise<RunResult>
  run(...params: QueryParam[]): Promise<RunResult>
  runSync(): RunResult
  runSync(params: QueryParam[]): RunResult
  runSync(...params: QueryParam[]): RunResult
  runManySync(rows: readonly (readonly QueryParam[])[]): RunResult
  raw(): PreparedStatement<unknown[]>
  raw(enabled: true): PreparedStatement<unknown[]>
  raw(enabled: false): PreparedStatement<Record<string, unknown>>
  raw(enabled?: boolean): PreparedStatement<Record<string, unknown> | unknown[]>
  close(): boolean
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
  max_plan_steps?: number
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
export interface CacheGetResult {
  value: Uint8Array | null
}
export type CacheExistsStatus = 'present' | 'absent' | 'maybe'
export interface CacheInvalidateResult {
  removed: number
}
export class CacheClient {
  scope(namespace: string): ScopedCacheClient
  get(namespace: string, key: string): Promise<Uint8Array | null>
  put(
    namespace: string,
    key: string,
    value: Uint8Array | string,
    opts?: CachePutOptions,
  ): Promise<void>
  exists(namespace: string, key: string): Promise<CacheExistsStatus>
  invalidate(namespace: string, key: string): Promise<void>
  invalidatePrefix(namespace: string, prefix: string): Promise<number>
  invalidateTags(namespace: string, tags: string[]): Promise<number>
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
  set(
    key: string,
    value: unknown,
    options?: { collection?: string; expireMs?: number; tags?: string[] },
  ): Promise<QueryResult>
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
  extend(deliveryId: string): Promise<QueryResult>
  consumer(options: QueueConsumerOptions): QueueConsumer
}
export class QueueConsumer {
  readonly status: QueueConsumerStatus
  start(): this
  stop(): Promise<void>
  requestStop(): this
  pause(): this
  resume(): this
  finished(): Promise<void>
}
export class TxClient {
  begin(): Promise<QueryResult>
  commit(): Promise<QueryResult>
  rollback(): Promise<QueryResult>
  run<T>(callback: (tx: RedDBTransaction) => T | Promise<T>): Promise<T>
}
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
  querySync(sql: `ASK ${string}`): AskQueryResult
  querySync(sql: string): QueryResult
  querySync(sql: string, params: QueryParam[]): QueryResult
  querySync(sql: string, ...params: QueryParam[]): QueryResult
  execute(sql: string): Promise<QueryResult>
  execute(sql: string, params: QueryParam[]): Promise<QueryResult>
  execute(sql: string, ...params: QueryParam[]): Promise<QueryResult>
  executeSync(sql: string): QueryResult
  executeSync(sql: string, params: QueryParam[]): QueryResult
  executeSync(sql: string, ...params: QueryParam[]): QueryResult
  prepare<TRow = Record<string, unknown>>(sql: string): PreparedStatement<TRow>
  insert(collection: string, payload: Record<string, unknown>): Promise<InsertResult>
  bulkInsert(
    collection: string,
    payloads: Array<Record<string, unknown>>,
  ): Promise<BulkInsertResult>
  transaction<T>(
    callback: (tx: RedDBTransaction) => T | Promise<T>,
  ): Promise<T>
  transactionSync<T>(callback: (tx: RedDBTransaction) => T): T
}
export class RedDB {
  readonly transport: string | null
  readonly helperSpecVersion: string
  readonly cache: CacheClient & ((namespace: string) => ScopedCacheClient)
  readonly queue: QueueClient & ((queue: string) => ScopedQueueClient)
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
  querySync(sql: `ASK ${string}`): AskQueryResult
  querySync(sql: string): QueryResult
  querySync(sql: string, params: QueryParam[]): QueryResult
  querySync(sql: string, ...params: QueryParam[]): QueryResult
  execute(sql: string): Promise<QueryResult>
  execute(sql: string, params: QueryParam[]): Promise<QueryResult>
  execute(sql: string, ...params: QueryParam[]): Promise<QueryResult>
  executeSync(sql: string): QueryResult
  executeSync(sql: string, params: QueryParam[]): QueryResult
  executeSync(sql: string, ...params: QueryParam[]): QueryResult
  prepare<TRow = Record<string, unknown>>(sql: string): PreparedStatement<TRow>
  insert(collection: string, payload: Record<string, unknown>): Promise<InsertResult>
  bulkInsert(
    collection: string,
    payloads: Array<Record<string, unknown>>,
  ): Promise<BulkInsertResult>
  transaction<T>(
    callback: (tx: RedDBTransaction) => T | Promise<T>,
  ): Promise<T>
  transactionSync<T>(callback: (tx: RedDBTransaction) => T): T
  tx(): TxClient
  exists(collection: string): Promise<boolean>
  list(): Promise<CollectionMeta[]>
  from<T extends Record<string, unknown> = Record<string, unknown>>(
    collection: string,
  ): TypedQueryBuilder<T>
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
export function connect(uri: string, options?: ConnectOptions): Promise<RedDB>
export const EMBEDDED_ONLY_MESSAGE: string
export const HELPER_SPEC_VERSION: string
export function uriToArgs(
  uri: string,
  auth?: { kind: 'token'; token: string } | null,
): string[]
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
export function parseUri(uri: string): ParsedUri
export function deriveLoginUrl(parsed: ParsedUri): string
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
  tls?: TlsOptions
}
export function connectRedwire(opts: RedWireConnectOptions): Promise<RedWireClient>
export class RedWireClient {
  call(method: string, params?: Record<string, unknown>): Promise<unknown>
  close(): Promise<void>
}
