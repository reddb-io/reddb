/** Local table SQL, transactions and persistence in browser-owned OPFS artifacts. */
export class BrowserError extends Error {
  readonly code: string
  constructor(code: string, message: string)
}

export interface RuntimeInfo {
  readonly abiVersion: 1
  readonly valueEncoding: 'reddb-json-v1'
  readonly capabilities: {
    readonly queryValidation: boolean
    readonly scalarQueries: boolean
    readonly storedQueries: boolean
    readonly storedQueryMode: 'read-write-tables'
    readonly sqlWrites: boolean
    readonly transactions: boolean
    readonly queryParameters?: boolean
    readonly databaseBackups?: boolean
    readonly databaseInspection?: boolean
    readonly localVault?: boolean
    readonly sync: boolean
  }
}

export interface Runtime {
  /** Compiled engine capabilities; does not imply OPFS availability on this host. */
  info(): Promise<RuntimeInfo>
  /** Parse with the canonical RQL front-end; does not execute the statement. */
  validateQuery(sql: string): Promise<void>
  /** Storage-free scalar SELECT only; does not read or mutate the artifact. */
  executeScalar(sql: string): Promise<{ columns: string[]; rows: unknown[][] }>
  /** Terminate the storage-independent worker, rejecting pending operations. */
  close(): Promise<void>
}

export type InteropResult =
  | { ok: true; result: unknown }
  | { ok: false; error: { code: string; message: string } }

export interface RuntimeBridge {
  /** info, validateQuery or executeScalar. Failures resolve as structured envelopes. */
  invoke(method: string, params?: Record<string, unknown>): Promise<InteropResult>
  /** Synchronous, idempotent cancellation, including during initialization. */
  close(): void
}

/** No OPFS or Web Locks required; scalar execution only. */
export function createRuntime(options?: { worker?: Worker }): Promise<Runtime>
/** Opens an ephemeral in-memory engine and probes a disposable OPFS file. Consumes the supplied Worker. */
export function probeBrowser(options?: { worker?: Worker }): Promise<{
  memory: boolean
  persistent: boolean
  reason: 'RUNTIME_UNSUPPORTED' | 'STORAGE_UNSUPPORTED' | 'STORAGE_DENIED' | 'STORAGE_QUOTA' | 'STORAGE_IO' | null
}>
/** JSON-safe adapter boundary; does not expose artifact mutation or stored-data queries. */
export function createInteropRuntime(options?: { worker?: Worker }): RuntimeBridge

export interface Artifact extends Runtime {
  generation(): Promise<string>
  readWal(): Promise<Uint8Array[]>
  readSnapshot(): Promise<Uint8Array | undefined>
  /** Low-level native WAL payloads, not SQL commands. */
  append(payloads: Uint8Array[]): Promise<void>
  /** Complete native store snapshot; the caller must fold in the committed WAL. */
  checkpoint(snapshot: Uint8Array, minWalBytes?: number): Promise<void>
  /** Flush/close through the owner before terminating the worker. */
  close(): Promise<void>
}

/** Open/create an exclusively owned OPFS .rdb file. Another owner returns FILE_BUSY. */
export function openArtifact(options: {
  name: string
  /** Fresh module Worker supplied by a bundler (e.g. Vite ?worker). The artifact owns its lifetime. */
  worker?: Worker
}): Promise<Artifact>

/** Scalars bind as AST literals; integer numbers must be safe and bigints fit i64/u64. */
export type QueryParameter = null | boolean | number | string | bigint

export interface LocalVault {
  /** Safe metadata; never returns credentials or key bytes. */
  status(): Promise<{ initialized: boolean; locked: boolean }>
  /** Existing Vaults are authenticated before any write. Creation is opt-in. */
  unlock(password: string, options?: { create?: boolean }): Promise<void>
  /** Clear the Worker-session opening key, preserving existing connections. */
  lock(): Promise<void>
  keys(): Promise<string[]>
  /** Explicit plaintext reveal. Never cache the result in persistent storage. */
  reveal(name: string): Promise<string | null>
  /** Put/delete participate in BEGIN/COMMIT/ROLLBACK alongside table changes. */
  put(name: string, value: string): Promise<void>
  delete(name: string): Promise<void>
}

export interface Database extends Runtime {
  /** Local file-owner Vault; no server principals, tenant policy or remote administration. */
  readonly vault: LocalVault
  /** Includes an aborted transaction awaiting ROLLBACK. */
  inTransaction(): Promise<boolean>
  /** Persisted catalog columns: table_name, column_name, data_type, nullable. */
  catalog(): Promise<{ columns: string[]; rows: unknown[][] }>
  /** SELECT only, over the host's allowed tables and equality-filtered source rows. */
  readQuery(sql: string, params: readonly QueryParameter[], scopes: readonly {table: string; field: string; value: QueryParameter}[]): Promise<{ columns: string[]; rows: unknown[][] }>
  /** SELECT and table SQL mutations; mutations return an affectedRows column. */
  query(sql: string, params?: readonly QueryParameter[]): Promise<{ columns: string[]; rows: unknown[][] }>
  /** Complete native .rdb image of committed state, at most 256 MiB. Pending SQL changes are excluded. */
  exportBackup(): Promise<Uint8Array>
  /** Release file ownership; standalone handles also terminate their Worker. */
  close(): Promise<void>
}

/** Recover an OPFS .rdb. Creation is explicit; corrupt existing files are preserved. */
export function openDatabase(options: {
  name: string
  /** Create a missing database. Defaults to false. */
  create?: boolean
  worker?: Worker
}): Promise<Database>

/** One initialized Worker, with at most one open database at a time. */
export interface DatabaseSession {
  /** The returned handle releases its file, but retains this session's Worker, on close. */
  openDatabase(options: { name: string; create?: boolean }): Promise<Database>
  /** Close the current file, discard uncommitted changes, and terminate the Worker. */
  close(): Promise<void>
}

/** Retain WASM initialization between file owners; callers must close the session when finished. */
export function createDatabaseSession(options?: { worker?: Worker }): Promise<DatabaseSession>

/** Restore a native .rdb image to a new name. Existing files are never overwritten. */
export function restoreDatabase(options: {
  name: string
  backup: Uint8Array
  worker?: Worker
}): Promise<Database>

/** JSON-safe, token-fenced session operations for JS-interop consumers. */
export interface DatabaseSessionBridge {
  /** ready, openDatabase, info, query, closeDatabase, close. Failures resolve as envelopes. */
  invoke(method: string, params?: Record<string, unknown>): Promise<InteropResult>
}

export function createInteropDatabaseSession(options?: { worker?: Worker }): DatabaseSessionBridge

/** The Rust embedded driver. Omit name for an isolated in-memory database. */
export function openEmbedded(options?: {
  name?: string
  create?: boolean
  /** Restore a .rdb into a new named OPFS file. */
  backup?: Uint8Array
  worker?: Worker
  /** Statements to execute only on creation, before returning the new database. */
  initialSql?: readonly string[]
  memoryBudgetBytes?: number
  /** False by default. A scoped session permits only query('ASK $1', [question])
   * against one OpenAI-compatible model. expiresAt is Unix time in milliseconds. */
  allowProviderRequests?: boolean | { ask: { baseUrl: string; model: string; token: string; expiresAt: number } }
}): Promise<{
  invoke(method: string, params?: Record<string, unknown>): Promise<unknown>
  readonly cache: import('./wasm/embedded-driver.js').RedDB['cache']
  /** Copy the recoverable .rdb including its committed WAL. Requires a named database. */
  exportBackup(): Promise<Uint8Array>
  /** Drop the scoped ASK token without closing the database or its transaction. */
  clearAskSession(): Promise<void>
  query(sql: string, params?: readonly unknown[]): Promise<{
    columns: string[]; rows: unknown[][]; statement: string; affected: number | { $uint: string }
  }>
  close(): Promise<void>
}>

/** Open the native JavaScript SDK in a Worker using memory://, tmp:// or a file:// OPFS path. */
export function connect(uri: string, options?: { worker?: Worker; memoryBudgetBytes?: number; allowProviderRequests?: boolean }): Promise<import('./wasm/embedded-driver.js').RedDB>
