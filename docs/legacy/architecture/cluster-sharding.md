# Cluster Sharding

This page documents RedDB's live multi-writer cluster sharding contract as
shipped in `crates/reddb-server/src/cluster/` and wired into `RedDBRuntime`,
HTTP, RedWire, and `RedDbSupervisor` gRPC.

The implementation lives under `crates/reddb-server/src/cluster/`, especially:

- `live_coordinator.rs` for live multi-writer request interception, 16-bit
  node-prefixed `EntityId` isolation, any-node forwarding, binary bulk
  routing, coalesced `RDCB` binary+zstd hot-mirror shipping, bounded
  scatter-gather & two-phase partial-state aggregations, online `join`/split/
  rebalance (`BackfillRange`), automatic unowned-range eviction, automatic
  RF=3 self-healing (`reconcile_cluster_health`), and range-level backup/restore.
- `ownership.rs` for collection range ownership, epochs, catalog versions, and
  the per-range public write gate.
- `slot.rs` for the hash-slot primitive: the fixed 16,384-slot map, the
  `shard_key -> BLAKE3 -> slot` function, and the slot-to-range-key encoding.
- `routing.rs` for any-node routing, forwarding, and `MOVED` redirect hints.
- `cross_range.rs` for cross-range transaction guardrails and read fanout
  contracts.
- `placement.rs`, `move_range.rs`, and `hot_mirror_failover.rs` for rebalance
  planning, range splits, and zero-RPO hot-mirror failover.
- `erasure.rs` and `archive_recovery.rs` for cold-tier `GF(2^8)` systematic
  Cauchy Reed-Solomon `k+m` erasure coding and checksum/watermark-verified
  `ArchivedRangeReplica` disaster recovery.

> [!WARNING]
> A cluster with several writing servers has no login yet. Run it only in a private network.

If you start a member with `--require-auth`, `--auth` or `--vault`, with `REDDB_REQUIRE_AUTH=true` or with
a first user, it stops with one of these messages:

```text
refusing to run auth bootstrap on a cluster-shaped boot (no explicit auth bootstrap input) — no concrete authority owner is available
REDDB_BOOTSTRAP_PRESET is not supported in cluster-shaped boots yet
```

A start without any of these options stops with the first message too. Add `--dev` or `--no-auth`.

## Current Status

| Capability | Status |
|---|---|
| Range ownership catalog replicated via `FileControlPlaneLog` | **Shipped** (`ownership.rs`, `live_coordinator.rs`, `supervisor.rs`) |
| Hash and ordered collection sharding modes (`PARTITION BY HASH (...)`) | **Shipped** (`Hash` live default; `Ordered` catalog mode supported) |
| Fixed hash-slot primitive (16,384 slots) wired on read/write/bulk paths | **Shipped** (`slot.rs`, `live_coordinator.rs`) |
| Any-node point routing, binary bulk forwarding & `MOVED` redirects | **Shipped** (`ForwardQuery`, `ForwardBulkInsert`, HTTP `421`, RedWire `0x31`) |
| Public write fencing by `(range_id, term, ownership_epoch)` | **Shipped** (`LogicalChangeApplier::apply_fenced`) |
| Coalesced binary + zstd (`RDCB`) RF=3 hot-mirror replication | **Shipped** (`ReplicateRangeBatch`, `change_record.rs`) |
| Automatic per-range hot-mirror failover, RF=3 self-healing & crash-rejoin catch-up | **Shipped** (`hot_mirror_failover.rs`, `BackfillRange`, `reconcile_cluster_health`) |
| Elastic `POST /cluster/join` (`auto_rebalance` default), split & unowned eviction | **Shipped** (`admin_ops.route.rs`, `live_coordinator.rs`) |
| 2D Space×Time Hypertable sharding (`PARTITION BY HASH` + local time chunks) | **Shipped** (`live_coordinator.rs`) |
| Bounded scatter-gather reads & two-phase partial-state metrics aggregations | **Shipped** (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `GROUP BY`, `ORDER BY`, `OFFSET`, `LIMIT`) |
| Cold-tier Reed-Solomon `k+m` `ArchiveReplica` & physical range backup/restore | **Shipped** (`erasure.rs`, `archive_recovery.rs`, `/cluster/range/backup`, `/cluster/range/restore`) |
| Automated cold-tier archival, retention rotation & hot-range auto-split policy | **Shipped** (`WireTieringPolicy`, `/cluster/tiering/policy`, `reconcile_cluster_health`) |
| Cross-range write transaction guardrail (`WriteTransactionReject::CrossRange`) | **Shipped** |
| Dedicated `SHARD BY` SQL alias (alongside `PARTITION BY HASH (...)`) | Planned ergonomic syntax sugar |
| Automatic cluster-wide result cache invalidation | Roadmap |

## Unit Of Sharding

RedDB shards a collection into owned ranges. A range is the unit that moves,
fails over, and accepts writes.

Each catalog entry records:

- `collection` and `range_id`
- `shard_key_mode`
- half-open `RangeBounds` as `[lower, upper)`
- current writer `owner`
- read/catch-up `replicas`
- `ownership_epoch`
- monotonic `catalog_version`
- placement metadata such as replication factor and attributes

The ownership catalog is global control-plane state. Every data member holds a
full replica of it and routes locally from that catalog. The catalog is not
itself sharded by the user-data sharding rules it describes.

Logical partitioning is a separate schema/query concept documented in
[Partitioning](../query/partitioning.md). Cluster shard/range ownership is a
physical placement and failover concept; the Cluster Supervisor owns live
placement state, not ordinary table DDL.

## Placement Authority And Range Owner

The operating model uses two accepted authority terms:

- **Placement Authority** is the control-plane authority for the ownership
  catalog slice of one collection group. It decides and publishes range owners,
  hot replicas, archive replicas, ownership epochs, catalog versions, and
  placement transitions for that collection group.
- **Range Owner** is the data-plane writer for one range at one ownership epoch.
  It accepts durable writes only while the current catalog assigns that exact
  `(collection, range_id, ownership_epoch)` to it.

A collection group is the Placement Authority scope. Small related collections
may share one collection group; a large collection may use its own collection
group as its operational domain. Move-range, split, rebalance, and promote
requests are planned within that collection group scope, then executed as
per-range, per-epoch handoffs. A Placement Authority is never a data file and is
not the writer for the user records in the ranges it governs.

Production clustered ranges use triple range replication in the placement model:

- the current Range Owner;
- at least one hot mirror that can become Range Owner after it proves it covers
  the range commit watermark and wins the ownership transition;
- an archive replica optimized for restore, compression, or long-retention
  recovery.

Archive replicas cannot promote directly. They are recovery sources, not hot
write-ready mirrors. Before an archive-sourced copy can become owner, recovery
must restore the bytes, validate checksums, validate the covered commit
watermark, and record the evidence. If the archive does not cover the latest
committed watermark, forced recovery must expose the resulting skipped-data or
RPO evidence instead of silently publishing a new owner.

Routers, drivers, and data members may hold routing caches or serving-graph
projections produced from Placement Authority state. Those caches are stale by
default: a move, split, failover, or catalog-version advance can invalidate
them. Stale topology is corrected by redirect/routing hints and topology
refresh, but those are repair and latency mechanisms, not write authority.
Correctness comes from owner-side epoch fencing: every public write still lands
on the Range Owner, and the Range Owner rejects the write if its expected
ownership epoch is no longer current.

Hot mirror failover follows the same boundary. The Placement Authority publishes
an ownership transition with a bumped epoch only after the chosen hot mirror has
the required range data evidence, especially commit-watermark coverage. The new
Range Owner then accepts writes under the new epoch; the old owner is fenced
from public writes even if some client or router still has stale topology.

This preserves the control-plane/data-plane split: control-plane consensus and
Placement Authority logs carry membership, ownership, placement, and recovery
decisions. User-data writes do not enter that log and are not authorized by a
routing cache. Durable user writes remain on the Range Owner data path, guarded
by the range commit policy, replication stream, and owner-side epoch fence.

## Hash Vs Ordered Ranges

There are two collection-level sharding modes:

| Mode | Bounds mean | Default | Good fit | Tradeoff |
|---|---|---:|---|---|
| `Hash` | Hash-token byte ranges | Yes | Even distribution and hotspot resistance | Ordered scans and range locality usually fan out |
| `Ordered` | Ordered shard-key byte ranges | No | Range locality and ordered scans | Sequential keys can create hot ranges |

This is the important bit: RedDB always stores shard ownership as ranges. In
`Hash` mode those ranges are over hash-token space. In `Ordered` mode those
ranges are over the ordered shard-key bytes. So the answer to "do we have range
and hash sharding?" is yes, but not as two unrelated systems: hash sharding is
implemented as ranges over a hashed keyspace.

Hash mode is also not `hash(key) % node_count` as the long-term cluster
contract. The intended contract is:

1. Hash the collection's shard key into a stable token.
2. Look up the token in the range ownership catalog.
3. Route to the owner of that token range.

That indirection is what avoids a full reshuffle every time the node count
changes. Adding capacity changes placement weights and creates move/split plans;
it does not change every key's owner by changing a modulo divisor. Consistent
hashing can still be useful for initial token/range layout, but the source of
truth is the versioned ownership catalog.

A collection cannot mix the two modes. The first range, or an explicit
collection declaration, fixes the collection's `ShardKeyMode`. Later catalog
updates that try to add a range of the other mode are rejected with
`ShardKeyModeMismatch`.

### Hash Slots

In `Hash` mode the indirection above is concrete: a shard key is first mapped to
a fixed *hash slot*, and slots are what the catalog ranges actually cover.

- The slot count is a cluster-format constant — `PRODUCTION_HASH_SLOT_COUNT =
  16_384` — not `node_count`. Adding or removing members does not remap the
  keyspace; it only moves which member owns a slot span.
- `hash_shard_key_to_slot` hashes the shard-key bytes with BLAKE3, takes the
  first 8 bytes big-endian, and reduces modulo the slot count. The mapping is
  stable and deterministic for a given key.
- Each slot encodes a big-endian `range_key`, so a contiguous slot span folds
  directly into the catalog's existing half-open `[lower, upper)` `RangeBounds`.
  A `RangeOwnership` entry in hash mode therefore represents a contiguous span
  of slots, and the catalog records which owner holds that span.

So a slot is the *logical* hash bucket and a range is still the *cataloged*
ownership unit. Point routing is formulaic — `shard key -> hash -> slot -> range
-> owner` — while ownership remains versioned catalog state that the supervisor
splits and moves. The user-facing routing example reads, in full hash mode:

```text
tenant_id='acme' -> hash -> slot 9381 -> range [8192, 12288) -> shard group -> owner
```

This slot layer is shipped in `slot.rs` and wired live into
`LiveClusterCoordinator` for tables (`PARTITION BY HASH (<col>)`), 2D Space×Time
Hypertables (`CREATE HYPERTABLE ... TIME_COLUMN <ts> CHUNK_INTERVAL '...'
PARTITION BY HASH (<space_col>)`), KV, and binary bulk ingestion. A dedicated
`SHARD BY` SQL syntax alias remains planned ergonomic sugar; see
[ADR 0055](../../../.red/adr/0055-cluster-slot-map-and-cross-shard-operations.md).

## Who Chooses The Mode

The choice is per collection, not per request.

By default, RedDB should place new clustered collections in `Hash` mode because
it gives the safest general-purpose distribution. A user or operator opts a
collection into `Ordered` mode only when locality matters more than uniform
spread, for example ordered scans over a tenant/time shard key.

Normal users should not have to hand-author every range boundary. Range
boundaries and ownership are control-plane state. The user chooses the
collection-level intent, then the cluster supervisor and placement planner
materialize ranges, split large or hot ranges, and move ownership through
explicit transitions. Low-level tests and administrative tooling may establish
or update ranges directly, but that is not the intended application workflow.

## Application And Operator Contract

From the application point of view, a clustered request names a collection and a
key. It does not pick a node, range id, modulo bucket, or owner. Routing derives
the owner from the catalog:

```text
(collection, key) -> shard key bytes -> token or ordered key -> owned range -> owner
```

The contract is intentionally split this way:

| Actor | Chooses | Does not choose |
|---|---|---|
| Application | Collection, key, and query shape | Node, range id, owner epoch, or range boundary |
| Collection declaration | Shard key and `Hash` or `Ordered` intent | Per-request placement |
| Cluster supervisor / placement planner | Range count, split points, replicas, and owner moves | Application semantics |
| Admin tooling / tests | Explicit catalog entries for drills and repair | Normal request routing |

Conceptually:

```text
users:  shard key = user_id, mode = Hash     # default, uniform distribution
events: shard key = tenant_id/time, mode = Ordered  # opt-in for locality
```

The exact public DDL/config syntax for declaring that intent belongs to the
runtime integration work. Until then, code and docs should describe the model as
a catalog contract, not as a finished user-facing cluster DDL surface.

**Create tables and queues while all servers of the cluster are up.** A server that misses
a `CREATE TABLE` accepts rows without rules such as `DEFAULT` and `UNIQUE`. The
[known issues](../reference/limitations.md#known-issues) say what to do when a server was
down or a `CREATE` was refused.

## Routing

Routing starts by resolving `(collection, key)` to exactly one half-open range in
the local ownership catalog.

If the local node owns that range, it executes locally. If it does not, the node
returns one of two correct decisions:

- Forward a safe single-key point operation to the current owner when forwarding
  is enabled and the payload is within budget.
- Redirect the caller with a routing hint containing owner, range, epoch, and
  catalog version.

Transactions, streams/cursors, explicitly unsafe operations, and oversized
payloads are redirected instead of hidden-forwarded. Those operations need to be
opened directly on the owner because their correctness depends on where the
session or stream runs.

All writes still pass the owner-side public write gate. Forwarding never bypasses
fencing: the owner checks that it is still the owner and that the caller's epoch
matches the current range epoch.

## Cross-Range Operations

The current contract is deliberately conservative.

| Operation | Behavior |
|---|---|
| Single-key point read/write | Route to one range owner; may be forwarded from a non-owner when safe |
| Write transaction touching one writer's ranges | Admitted to that writer, even if it touches several ranges owned by that writer |
| Write transaction touching multiple writers | Rejected as unsupported; there is no hidden two-phase commit |
| `INSERT ... ON CONFLICT (column) DO UPDATE` | Runs if the conflict columns include the shard key; refused otherwise, because the row to update can belong to another server |
| Best-effort multi-key read | Requires explicit fanout when it crosses owners, enforces owner/range/target budgets, and is not a global snapshot |
| Consistent multi-key read | Requires a global safe watermark covering every touched range |
| Distributed two-phase metrics aggregations (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `GROUP BY`, `ORDER BY`, `OFFSET`, `LIMIT`) | Shipped via per-owner partial-state merge with zero RF=3 double-counting |

This means cross-writer ACID is not part of the current cluster contract. If an
application needs a business workflow that spans writers, the first expected
pattern is a saga or another explicit compensating workflow above RedDB, not an
implicit distributed transaction in the engine.

Best-effort fanout is deliberately not transparent magic. The planning model
admits same-owner reads by default, but a read that would scatter across owners
must opt into fanout and fit within caller-supplied owner, range, and target
budgets. The plan also carries trace metadata — target count, owner count, range
count, and whether partial results are allowed — so the transport/executor layer
can expose scatter behavior instead of hiding it behind a normal-looking query.

## Caching

There is no automatic cluster-wide result cache or cross-range cache
invalidation layer in the current cluster runtime.

Safe caching rules for future cluster work are:

- Point caches must include enough ownership context to avoid serving stale
  owner data after a move, such as range id plus ownership epoch or catalog
  version.
- Cross-range aggregate caches must be keyed by query shape plus topology
  generation and per-range safe watermarks.
- A range move, split, owner epoch change, or catalog version advance must be
  enough to invalidate cached routing or cached aggregate answers.
- Best-effort read fanout may cache best-effort answers, but it must not label
  them as globally consistent unless every leg was pinned to a safe watermark.

Until that invalidation layer exists, docs and examples should not claim Redis
Cluster-style automatic cache coherence for clustered RedDB.

## Rebalancing And Hotspots

The placement planner uses two signals:

- Primary signal: bytes used versus weighted capacity. This protects
  availability by moving ranges away from members that are over their fair share
  of disk.
- Secondary signal: recent read/write traffic. This identifies hot ranges and
  proposes hotspot relief when a target has capacity headroom.

The planner only returns a plan. Nothing moves implicitly.

A planned move is then classified as either a whole-range move or a
split-and-move. Large or hot ranges are split first so only part of the keyspace
moves. Cutover follows the safe move-range flow:

1. Copy a consistent physical snapshot of the range to the target.
2. Catch up by replaying the range-indexed log to the live commit watermark.
3. Move write authority through the fenced handoff transition.
4. Bump the ownership epoch so the old owner is fenced from future public
   writes.

Interrupted moves fail safe: the target is promoted only if its persisted
catch-up position covers the range commit watermark. Otherwise the catalog stays
unchanged and the old owner remains authoritative.

### Placing hot mirrors on separate hosts

When several members share a physical host, configure the same member-to-host
map on every member before startup. Include future members before joining them.
For example, six members share three hosts here.

```sh
export REDDB_CLUSTER_FAILURE_DOMAINS=node-1=pi01,node-2=pi01,node-3=pi02,node-4=pi02,node-5=pi03,node-6=pi03
```

At RF 3, initial hash placement prefers one copy per host. Repair prefers a
missing host. A full `POST /cluster/rebalance` with an empty JSON object can
replace colocated hot mirrors on existing ranges, even when member loads are
balanced. Inspect `owner_id` and `hot_mirror_replicas` in `GET /cluster/topology`
after the move. A targeted owner transfer can temporarily leave copies together.

Without a voter list the map is local startup configuration. RedDB does not discover Kubernetes host
assignments or enforce agreement between members. Unmapped members share one
unknown domain. With too few domains, RedDB keeps the requested number of
copies on distinct members when possible. A missing map preserves node-based
placement. An invalid map logs a warning and falls back to node-based placement.
This policy does not change quorum or cold archive placement.

### Automatic admission with a fixed voting set

Use this opt-in mode for a new sharded cluster with stable, predeclared
addresses. Set the same inventory on every member, including future workers.
Set `REDDB_NODE_ID` separately on each member and supply the same nonempty
`REDDB_SUPERVISOR_SHARED_SECRET` from a secret store. Protect the transport
and the administrative endpoints. The inventory hash detects configuration
differences and does not authenticate an individual machine.

```sh
export REDDB_TOPOLOGY=cluster REDDB_CLUSTER_ID=lab
export REDDB_CLUSTER_PEERS='a=grpc=http://a:55055;http=http://a:5000;redwire=a:5050,b=grpc=http://b:55055;http=http://b:5000;redwire=b:5050,c=grpc=http://c:55055;http=http://c:5000;redwire=c:5050,d=grpc=http://d:55055;http=http://d:5000;redwire=d:5050'
export REDDB_CLUSTER_VOTERS=a,b,c
export REDDB_CLUSTER_FAILURE_DOMAINS=a=h1/d1,b=h2/d2,c=h3/d3,d=h4/d4
export REDDB_CLUSTER_REPLICATION_FACTOR=3 REDDB_CLUSTER_COMMIT_POLICY=quorum
export REDDB_SUPERVISOR_HEARTBEAT_MS=120 REDDB_SUPERVISOR_LEASE_SAFETY_MARGIN_MS=800
export REDDB_SUPERVISOR_LEASE_WINDOW_MS=1100 REDDB_CLUSTER_FAILOVER_MS=2000
export REDDB_SUPERVISOR_ELECTION_TIMEOUT_MS=1600 REDDB_SUPERVISOR_ELECTION_JITTER_MS=300
```

The separate stateless router doesn't work with `REDDB_CLUSTER_VOTERS` yet. Send
requests directly to the members. See the
[known issues](../reference/limitations.md#known-issues).

Voters also store data. Use an odd number of at least three, on different
hosts, sufficient for the initial RF. A worker contributes to range replication
according to placement and never changes the voting majority. Disk IDs are
optional and globally scoped. Multiple pods on one host still share a failure
domain even with independent disks. Do not reuse a disk ID across hosts.

Start the voters, then start `d`. The leader probes pending addresses in
rotation and commits matching members through the control log. It repairs
copies before balancing stable members. A returning member with the same ID
should keep the same endpoint. Keep voter storage durable. Changing the voter
set, replacing a voter with an empty disk, and rolling between different
inventories are outside this protocol. Omitting `REDDB_CLUSTER_VOTERS` keeps
the existing manual admission mode.

The timing example is for a local network. Configure heartbeat < safety margin
< lease window < unreachable threshold and election timeout >= lease window.
Allow for storage stalls and network jitter. The threshold starts recovery and
does not bound its completion time.

### Operator topology across deployments

Request `GET /cluster/status?members=1` with operator read access. The optional
`topology` object has `version: 1`, `kind`, `group_id`, `node_id` (the observer)
and `nodes`. Keep older routing consumers on their existing endpoints.

| Kind | Group identifier | Node roles |
| --- | --- | --- |
| `standalone` | Local node ID | `standalone` |
| `replicated` | Current primary ID, unknown until first exchange on replicas | `primary`, `replica` |
| `sharded` | Cluster ID | `member`, `witness` |

A primary change can change the replicated group ID. Refresh trust when this
happens. Each node has `node_id` and `role`. Optional fields include `http_addr`,
`ready`, `age_ms`, `volume_total_bytes` and `volume_available_bytes`. Missing or
null measurements mean unknown. Zero available bytes means full. A shared volume
may appear on multiple machines. Never add these numbers to infer usable space.

Registered replicas exchange local samples with the primary about every two
seconds using the replication stream permission. The primary returns the group
view, including sibling replicas. Remote volume observations expire after eight
seconds. Managed shard probes expire after five seconds. These samples neither
acknowledge WAL nor authorize writes. Continue checking the replication link
and the target's own readiness before use.

**Don't use automatic failover in a Primary/Replica deployment yet. Leave
`REDDB_SUPERVISOR_PEERS` unset on all members.** With that variable, the servers
can elect a new primary while the old one still accepts writes, and
[confirmed rows are lost](../reference/limitations.md#known-issues).

For a manual promotion, a lost connection alone cannot establish that the former
primary stopped accepting writes. Fence the former primary and verify the intended
replica's committed position before issuing a manual promotion. Topology polling and changing a
client's entry point never issue a promotion.

In red-ui, **Cluster → Live topology → Entry failover** accepts trusted external
HTTP origins for the current session, including Docker port mappings. An
explicitly trusted origin may receive the current bearer token. Anonymous
sharded sessions can discover advertised entries with the same scheme and host.
The client verifies the group, reciprocal membership, role and readiness before
switching. A replica remains read-only. The client never automatically resends
SQL after losing contact. Use the range catalog for sharded placement.

### Client discovery and failover contract

- Use stable seeds to request `GET /cluster/topology`. Check `cluster_id`
  before updating a cache. Peer DNS must work during startup. Use
  `/health/live` to monitor the process and `/health/ready` for client traffic.
  In managed mode readiness requires local admission and a valid lease.
  A ready router can own zero ranges.
- Managed HTTP responses add `pending_members` (IDs), `admitted` and
  `lease_valid` (both local to the responding node). Peer objects add
  `control_voter`, `host_id` and optional `disk_id`. Absent fields on older
  servers mean unknown. The peer list describes membership, not reachability.
  The topology protobuf and RedWire redirect encoding are unchanged.
- For hash routing use the collection, slot interval `[slot_start, slot_end)`,
  `range_id`, `owner_id`, owner endpoint for the transport, and
  `ownership_epoch`. Refresh on redirects, endpoint failure and periodically.
  The root `catalog_version` is not a unique revision of the response.
  Adding a peer or moving one range may leave it unchanged. Compare the
  member list and individual range epochs and versions even on a tie.
  Do not regress an epoch or combine ranges from different snapshots.
  Hot mirrors are replication targets. The supervisor leader coordinates
  placement. Neither role establishes which member accepts a range write.
- On HTTP 421 with `code=MOVED`, consume the `moved` hint, refresh topology
  and bound redirects. On transport loss refresh from another ready seed.
  Only replay a safe read or a request known to have been rejected before
  execution. A disconnected write or HTTP 504 `commit_uncertain` needs
  reconciliation. Never replay a transaction or arbitrary write automatically.
- Primary/Replica keeps its own discovery and promotion protocol. A sharded
  supervisor election does not promote a database-wide Primary. Clients
  must select the appropriate routing mode explicitly.

Client regression case from a six-to-seven member expansion, with hash slots
9557 through 10921 for `clientes/8`. A cache keyed solely on the root version
would keep sending writes to node-6 after the transfer.

| Peers | Root catalog version | Range version | Ownership epoch | Owner |
| --- | --- | --- | --- | --- |
| 6 | 4 | 2 | 2 | node-6 |
| 7 | 4 | 4 | 3 | node-7 |

## Properties

The cluster sharding model is designed around these properties:

- One writer owns each range at a time.
- Replicas can hold read/catch-up copies, but public writes route to the owner.
- Ownership epochs fence stale owners below routing.
- Catalog versions reject stale or out-of-order ownership updates.
- Ranges within a collection are half-open and non-overlapping.
- A collection is either hash-sharded or ordered-range-sharded, never both.
- Placement plans do not mutate state; moves happen through explicit
  transitions.
- Cross-writer transactions are rejected instead of partially committed.

## Not Yet Promised

Do not claim these as shipped production behavior until dedicated work lands:

- A dedicated `SHARD BY` SQL alias (use `PARTITION BY HASH (<col>)` today).
- Automated age/size policy scheduling for cold-tier Reed-Solomon archival
  (operator/API triggers via `POST /cluster/range/backup` and
  `POST /cluster/range/restore` are shipped today).
- Automatic cluster-wide result cache invalidation.
- Transparent ACID transactions (2PC) across multiple range owners.
- Cross-shard SQL `JOIN`s or global secondary indexes / global cross-shard
  uniqueness constraints without compensating writes.
