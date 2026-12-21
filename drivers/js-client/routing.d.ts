/** Shared connection lifecycle for runtime-specific transports. */
export type ConnectionMode = 'read-write' | 'read-only'
export type RoutingMode = 'auto' | 'direct' | 'single-endpoint'

export interface RoutingTransport {
  binaryQueryParams?: boolean
  call(method: string, params?: Record<string, unknown>): Promise<any>
  close(): Promise<void> | void
}
export interface RoutingReadOptions {
  consistency: 'strong' | 'local' | 'bounded_staleness'
  maxLagMs?: number
}
export interface RoutingClientOptions {
  forcePrimary?: boolean
  mode?: ConnectionMode
  routing?: RoutingMode
  maxLagMs?: number | null
  allowPrimaryFallback?: boolean
  clusterHttpSeed?: string | null
  clusterHttpFetch?: typeof fetch
  now?: () => number
  random?: () => number
}
export interface ResolvedRoutingOptions {
  mode: ConnectionMode
  routing: RoutingMode
  maxLagMs: number | null
  allowPrimaryFallback: boolean
  clusterHttpSeed: string | null
  forcePrimary: boolean
}
export function parseConnectionMode(raw?: string | null): ConnectionMode
export function parseRoutingMode(raw?: string | null): RoutingMode
export function resolveRoutingOptions(
  params?: URLSearchParams | null,
  options?: RoutingClientOptions,
  protocol?: string,
): ResolvedRoutingOptions
export const HASH_SLOT_COUNT: 16384
export const HASH_SLOT_GOLDEN_VECTORS: ReadonlyArray<readonly [Uint8Array, number]>
export function blake3(input: Uint8Array | string): Uint8Array
export function hashShardKeyToSlot(shardKey: Uint8Array | string): number
export function hashShardKeyToRangeKey(shardKey: Uint8Array | string): Uint8Array

export class ClusterRoutingCache {
  readonly size: number
  applyTopology(json: Record<string, unknown>, protocol: string): number
  applyMoved(moved: Record<string, unknown>, protocol: string): boolean
  routeKey(collection: string, shardKey: string | Uint8Array): {
    collection: string
    rangeId: number
    slotStart: number
    slotEnd: number
    ownerId: string
    ownerAddr: string
    hotMirrorReplicaAddrs: string[]
    ownershipEpoch: number
    catalogVersion: number
    shardColumn: string
  } | null
}

export class RoutingClient implements RoutingTransport {
  constructor(
    seed: string,
    client: RoutingTransport,
    dial: (address: string, signal: AbortSignal) => Promise<RoutingTransport>,
    protocol: string,
    options?: RoutingClientOptions,
  )
  binaryQueryParams: boolean
  readonly connectionMode: ConnectionMode
  readonly effectiveRoutingMode: 'direct' | 'single-endpoint'
  initialize(): Promise<this>
  call(method: string, params?: Record<string, unknown>): Promise<any>
  queryWithOptions(sql: string, options: RoutingReadOptions, params?: unknown[]): Promise<any>
  queryForKey(collection: string, shardKey: string | Uint8Array, sql: string, params?: unknown[]): Promise<any>
  close(): Promise<void>
}
