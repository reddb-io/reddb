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
  info(): Promise<RuntimeInfo>
  validateQuery(sql: string): Promise<void>
  executeScalar(sql: string): Promise<{ columns: string[]; rows: unknown[][] }>
  close(): Promise<void>
}

export type InteropResult =
  | { ok: true; result: unknown }
  | { ok: false; error: { code: string; message: string } }

export interface RuntimeBridge {
  invoke(method: string, params?: Record<string, unknown>): Promise<InteropResult>
  close(): void
}

export function createRuntime(options?: { worker?: Worker }): Promise<Runtime>
export function probeBrowser(options?: { worker?: Worker }): Promise<{
  memory: boolean
  persistent: boolean
  reason: 'RUNTIME_UNSUPPORTED' | 'STORAGE_UNSUPPORTED' | 'STORAGE_DENIED' | 'STORAGE_QUOTA' | 'STORAGE_IO' | null
}>
export function createInteropRuntime(options?: { worker?: Worker }): RuntimeBridge

export interface Artifact extends Runtime {
  generation(): Promise<string>
  readWal(): Promise<Uint8Array[]>
  readSnapshot(): Promise<Uint8Array | undefined>
  append(payloads: Uint8Array[]): Promise<void>
  checkpoint(snapshot: Uint8Array, minWalBytes?: number): Promise<void>
  close(): Promise<void>
}

export function openArtifact(options: {
  name: string
  worker?: Worker
}): Promise<Artifact>

export type QueryParameter = null | boolean | number | string | bigint

export interface LocalVault {
  status(): Promise<{ initialized: boolean; locked: boolean }>
  unlock(password: string, options?: { create?: boolean }): Promise<void>
  lock(): Promise<void>
  keys(): Promise<string[]>
  reveal(name: string): Promise<string | null>
  put(name: string, value: string): Promise<void>
  delete(name: string): Promise<void>
}

export interface Database extends Runtime {
  readonly vault: LocalVault
  inTransaction(): Promise<boolean>
  catalog(): Promise<{ columns: string[]; rows: unknown[][] }>
  readQuery(sql: string, params: readonly QueryParameter[], scopes: readonly {table: string; field: string; value: QueryParameter}[]): Promise<{ columns: string[]; rows: unknown[][] }>
  query(sql: string, params?: readonly QueryParameter[]): Promise<{ columns: string[]; rows: unknown[][] }>
  exportBackup(): Promise<Uint8Array>
  close(): Promise<void>
}

export function openDatabase(options: {
  name: string
  create?: boolean
  worker?: Worker
}): Promise<Database>

export interface DatabaseSession {
  openDatabase(options: { name: string; create?: boolean }): Promise<Database>
  close(): Promise<void>
}

export function createDatabaseSession(options?: { worker?: Worker }): Promise<DatabaseSession>

export function restoreDatabase(options: {
  name: string
  backup: Uint8Array
  worker?: Worker
}): Promise<Database>

export interface DatabaseSessionBridge {
  invoke(method: string, params?: Record<string, unknown>): Promise<InteropResult>
}

export function createInteropDatabaseSession(options?: { worker?: Worker }): DatabaseSessionBridge

export function openEmbedded(options?: {
  name?: string
  create?: boolean
  backup?: Uint8Array
  worker?: Worker
  initialSql?: readonly string[]
  memoryBudgetBytes?: number
  allowProviderRequests?: boolean | { ask: { baseUrl: string; model: string; token: string; expiresAt: number } }
}): Promise<{
  invoke(method: string, params?: Record<string, unknown>): Promise<unknown>
  readonly cache: import('./wasm/embedded-driver.js').RedDB['cache']
  exportBackup(): Promise<Uint8Array>
  clearAskSession(): Promise<void>
  query(sql: string, params?: readonly unknown[]): Promise<{
    columns: string[]; rows: unknown[][]; statement: string; affected: number | { $uint: string }
  }>
  close(): Promise<void>
}>

export function connect(uri: string, options?: { worker?: Worker; memoryBudgetBytes?: number; allowProviderRequests?: boolean }): Promise<import('./wasm/embedded-driver.js').RedDB>
