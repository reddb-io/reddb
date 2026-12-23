# Distributed Architecture & Roadmap

RedDB ships **single-node**, **primary-replica**, and **multi-writer sharded
cluster** runtimes. This page documents the verified state of the distributed
engine in production code today and the explicit scope that remains on the
roadmap.

> [!WARNING]
> A cluster with several writing servers has no login yet. Run it only in a private network.
> A primary with replicas can have a login.

## What ships today

* **Primary-replica WAL replication & quorum policies** — primary writes to WAL;
  replicas stream and apply with `CommitPolicy::Local`, `Quorum`, `AckN`,
  `RemoteWal`, and `All`. See `crates/reddb-server/src/replication/logical.rs`.
  **Automatic failover is not ready for use.** The Supervisor and its Witness
  voting nodes (`--role witness`, ADR 0030 / ADR 0052) are in the code, but a
  failover [can lose confirmed rows](../reference/limitations.md#known-issues).
  Don't set `REDDB_SUPERVISOR_PEERS` for a primary with replicas.
* **Durable control-plane consensus log** — `SupervisorNode` persists
  `FileLastVoteStore`, `FileTermStore`, `FileWatermarkStore`, and
  `FileControlPlaneLog` (`MembershipChange`, `OwnershipTransition`,
  `LeaderConfiguration`) replicated across voting quorum over `RedDbSupervisor`
  gRPC without ever putting user data in the consensus log (ADR 0052).
* **Live multi-writer sharded cluster (`LiveClusterCoordinator`)** —
  `crates/reddb-server/src/cluster/live_coordinator.rs` mounts the 16,384-slot
  BLAKE3 hash-slot ownership catalog (`ShardOwnershipCatalog`) directly onto
  `RedDBRuntime`, HTTP, RedWire, and gRPC:
  * **16-bit node-prefixed `EntityId`s** prevent ID collisions across concurrent
    multi-writer nodes.
  * **Any-node routing** forwards safe single-key reads, writes, and binary bulk
    inserts over pooled HTTP/2 channels (`ForwardQuery` / `ForwardBulkInsert`)
    or emits typed `MOVED` redirects (`421` + `X-RedDB-Moved` / RedWire `0x31`)
    under `RoutingPolicy::redirect_only()`.
  * **Owner-side epoch fencing & hot-mirror replication** — every range write is
    fenced by `RangeAuthority` `(range_id, term, ownership_epoch)` inside
    `LogicalChangeApplier::apply_fenced` and shipped to `RF-1` hot mirrors via
    coalesced compact binary + opportunistic zstd (`RDCB`) `ReplicateRangeBatch`
    frames.
  * **2D Space×Time Hypertable sharding** — `CREATE HYPERTABLE ... TIME_COLUMN
    ts CHUNK_INTERVAL '1h' PARTITION BY HASH (space_col)` shards horizontally by
    space key across cluster writers while preserving local event-time chunk
    pruning on every node.
  * **Bounded scatter-gather reads & two-phase partial-state aggregations** —
    executes `COUNT(*)`, `COUNT(col)`, `SUM`, `AVG`, `MIN`, `MAX`, `GROUP BY`,
    `ORDER BY`, `OFFSET`, and `LIMIT` across participating range owners with
    zero RF=3 mirror double-counting.
  * **Online elastic scaling, unowned eviction & automatic self-healing** —
    one-call `POST /cluster/join` (`auto_rebalance` enabled by default for data
    nodes), `POST /cluster/split`, and `POST /cluster/rebalance` move ranges
    online via fenced binary `BackfillRange` snapshots; nodes leaving a range's
    replica set evict unowned rows asynchronously; the Supervisor leader's
    background `reconcile_cluster_health` loop automatically repairs
    under-replicated ranges and catches up restarted/lagging hot mirrors with
    zero deleted-row resurrection.
  * **Cold-tier Reed-Solomon `k+m` erasure coding & physical range
    backup/restore** — pure-Rust `GF(2^8)` systematic Cauchy Reed-Solomon
    (`crates/reddb-server/src/cluster/erasure.rs`) plus live `ArchivedRangeReplica`
    recovery (`archive_recovery.rs`), `StoreArchiveShard` / `FetchArchiveShard` /
    `DeleteArchiveShard` / `ExportRangeArchive` RPCs, and
    `POST /cluster/range/backup` + `POST /cluster/range/restore` cut cold
    storage overhead from `3.0x` (RF=3) to `1.5x` (`2+1` / `4+2`) while
    surviving up to `m` simultaneous node losses or silent on-disk bit-rot
    (detected via per-shard CRC32) and enabling isolated single-range repair.

## Capability status matrix

| Capability | Status |
|------------|--------|
| Fixed 16,384 hash-slot map & ownership catalog (ADR 0037 / ADR 0055) | **Shipped** (`slot.rs`, `ownership.rs`, `live_coordinator.rs`) |
| Durable Raft-equivalent control-plane consensus & Witness nodes (ADR 0052) | **Shipped** (`supervisor.rs`, `FileControlPlaneLog`) |
| Any-node point routing, binary bulk forwarding & `MOVED` redirects | **Shipped** (`ForwardQuery`, `ForwardBulkInsert`, `ClusterClient`, `ClusterRedWireClient`) |
| Per-range RF=3 hot-mirror replication (`RDCB` binary+zstd) & automatic failover | **Shipped** (`ReplicateRangeBatch`, `hot_mirror_failover.rs`) |
| Distributed scatter-gather reads & two-phase partial-state metrics aggregations | **Shipped** (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `GROUP BY`, `ORDER BY`, `OFFSET`, `LIMIT`) |
| Online `join` + `auto_rebalance`, range split, unowned-row eviction & self-healing | **Shipped** (`BackfillRange`, `reconcile_cluster_health`) |
| Cold-tier Reed-Solomon `k+m` erasure archives & isolated range backup/restore | **Shipped** (`erasure.rs`, `archive_recovery.rs`, `/cluster/range/backup`, `/cluster/range/restore`) |
| Policy-driven automated cold-tier archival, retention GC & hot-range auto-split | **Shipped** (`WireTieringPolicy`, `/cluster/tiering/policy`, `reconcile_cluster_health`) |
| Cross-range write transaction guardrail (`WriteTransactionReject::CrossRange`) | **Shipped** (explicitly rejected; no hidden 2PC) |
| Dedicated `SHARD BY` SQL alias (alongside `PARTITION BY HASH (...)`) | Planned ergonomic syntax sugar |
| Per-range mutable hot-tier `.rdb` files (ADR 0045 hot-tier split) | Roadmap (today hot-tier shares one `.rdb` per node; cold shards are per-range directories) |
| External object-storage cold-archive offload backend | Roadmap (distributed cluster-node RS shard tiering shipped today) |
| Automatic cluster-wide result cache invalidation | Roadmap |
| Cross-region async cluster replication tooling | Roadmap |

## Architecture

```
              ┌─────────────────────────────────────┐
              │    Any Cluster Data Node / Router   │
              │  planner + 16,384-slot catalog map  │
              └──────────────────┬──────────────────┘
                                 │
          Supervisor Control Plane (FileControlPlaneLog)
         membership · ownership epochs · archive manifests
                                 │
      ┌──────────────────────────┼──────────────────────────┐
      ▼                          ▼                          ▼
┌────────────────┐       ┌────────────────┐       ┌────────────────┐
│  Shard Group A │       │  Shard Group B │       │  Shard Group C │
│  owner + RF-1  │       │  owner + RF-1  │       │  owner + RF-1  │
│  hot mirrors   │       │  hot mirrors   │       │  hot mirrors   │
│  + RS cold dir │       │  + RS cold dir │       │  + RS cold dir │
└────────────────┘       └────────────────┘       └────────────────┘
```

User-facing sharding and internal placement remain strictly separated:

| Layer | Who chooses it | Example |
|-------|----------------|---------|
| Logical shard key | User DDL (`PARTITION BY HASH (col)`) or collection-kind default | `PARTITION BY HASH (db_id)`, primary key, document id |
| Shard key mode | RedDB default (`Hash`); `Ordered` catalog mode supported | Hash by default for hotspot resistance |
| Hash slot / range span | RedDB control plane (16,384 slots) | slot `9381` in range `[8192, 12288)` |
| Range owner & hot mirrors | RedDB Supervisor control plane | owner `node-2`, hot mirrors `["node-3", "node-1"]`, `epoch = 2` |
| Cold archive shards | RedDB Reed-Solomon `k+m` placement | `2+1` or `4+2` shards in `archive_shards/<coll>/range_<id>/` |

Query flow:

1. Client sends SQL, KV, or binary bulk traffic to any data node (or directly to
   the owning node using a topology-aware client).
2. Coordinator extracts the shard key when present and resolves
   `shard key -> BLAKE3 -> slot (0..16,383) -> range -> owner`.
3. Single-shard point reads/writes execute locally on the owner or forward over
   pooled HTTP/2 (max 1 hop) — or return a typed `MOVED` redirect when
   redirect-only mode is enabled.
4. Bounded cross-shard reads scatter concurrently to participating range owners,
   filter each leg strictly to locally owned slot spans (zero RF=3 mirror
   double-counting), compute partial aggregate state locally when aggregating,
   and merge/sort/offset/limit at the coordinator.

## Non-goals

* **Multi-leader writes on the same range** — every range stays single-writer
  per ownership epoch to avoid conflict-resolution anomalies.
* **Global secondary indexes** — indexes stay shard-local.
* **Cross-shard joins** — deferred until distributed join memory/spill budgets
  are specified and proven.
* **Hidden 2PC ACID across shard groups** — write transactions spanning multiple
  range owners are rejected with `WriteTransactionReject::CrossRange`; use
  co-located shard keys or explicit application sagas.
* **Timestamp-only sharding for high-throughput metrics/logs** — use 2D
  Space×Time Hypertables (`PARTITION BY HASH (tenant_or_db_id)` + `TIME_COLUMN`)
  so concurrent ingestion fans out across every cluster writer instead of
  hot-spotting the newest time range.
