import type { RedDB } from './wasm/embedded-driver.js'

export interface SyncRow {
  id: string
  revision: string
  body: string | null
}

export interface SyncDraft extends SyncRow {
  base_rev: string
}

export interface SyncConflict {
  status: 'conflict'
  draft: SyncDraft
  server: SyncRow
}

interface Remote {
  query(sql: string, ...params: (string | null)[]): Promise<{ rows: Record<string, unknown>[] }>
}

export function syncTable(local: RedDB, options: { table: string, drafts: string }): {
  prepare(): Promise<void>
  read(id: string): Promise<SyncDraft | undefined>
  pending(after?: string): Promise<string[]>
  edit(draft: SyncDraft, body: string | null): Promise<void>
  sync(remote: Remote, id: string): Promise<{ status: 'synced' } | SyncConflict>
  resolve(conflict: SyncConflict, body: string | null): Promise<void>
}
