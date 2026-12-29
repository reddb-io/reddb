# ADR 0088 — Regional, global and edge replication

Status: proposed
Date: 2026-12-29

## Decision to make

Where can a write be accepted, what must survive before the client sees
success, and what can a reader see during an outage? Answer those questions
per workload. One deployment may collect regional samples, host a shared
workspace and ingest offline device streams.

| Use case | Who writes | What success means in this proposal | When connectivity fails |
| --- | --- | --- | --- |
| Regional (simple cluster) | One owner per range inside a region | The configured regional data quorum has durably recorded the write | A fenced successor may take over inside the region. Loss of the whole region is outside this guarantee. |
| Global, strict | One owner per range, placed near demand | Regional durability plus recoverable commit evidence and data in at least one other permitted region | Stop confirming writes if either requirement becomes impossible. Promote automatically only with proof of safety. |
| Global, asynchronous | Owner of explicitly designated, reconstructible data | Regional durability. Remote recovery can lag. | Continue locally with visible replication lag. Losing the region can lose the unsent tail. |
| Edge (offline) | A device writes its own stream | Local persistence permits offline use. A separate receipt proves custody elsewhere. | The device buffers samples. The cloud serves the last synchronized state read-only with its age and gaps. |

These are design targets. The [qualification plan](0088/qualification.md)
defines the evidence needed before advertising each one. No SQL syntax, new
driver mode, rollout default or service-level objective is established here.

## Boundaries in RedDB

Keep the four client modes in [ADR 0081](0081-four-deployment-mode-driver-contract.md).
Regional and Global use cluster routing. Edge synchronizes an embedded store
or gateway with a receiving service. An offline sensor never joins the
Supervisor quorum or sits on another writer's commit path.

Preserve [ADR 0064](0064-placement-authority-and-range-owner.md). A Placement
Authority publishes the catalog for a collection group. Each physical range
has one Range Owner and an ownership epoch. Regional installations that
share a global range must agree on that authority. Two independent local
primaries cannot each claim the same key during a partition.

The [Supervisor](0052-cluster-supervisor-control-plane-consensus.md) orders
ownership changes. A control-plane vote proves nothing about which user
writes reached storage. Today [cluster mirror acknowledgements](../../crates/reddb-server/src/cluster/live_coordinator/mirror_rebalance.rs)
count replicas. The [primary-replica quorum tracker](../../crates/reddb-server/src/replication/quorum.rs)
also has a region mode. Its existence alone gives a sharded range no
geographic guarantee.

The database owns routing, durability, fencing, recovery and progress
evidence. Infrastructure supplies verified failure domains, capacity and
replacement nodes. Applications choose partition keys, access rules,
freshness requirements and the business meaning of a credit or sample.

## A global write and a regional outage

1. Route the key to its owner using the current catalog. Bind the operation
   ID, range, epoch and log position to the write. Reject stale authority.
2. Replicate locally and remotely in parallel. A strict success needs the
   local data quorum and at least one eligible full data replica in another
   region with a durable, gap-free log through the operation. A witness,
   archive, relay or in-memory receipt cannot satisfy this condition.
3. Preserve enough evidence outside the owner's region to recover the
   committed prefix and deduplicate retries. A remote log entry by itself
   does not establish the commit decision. A lost reply may leave the
   outcome uncertain. Resolve it by operation ID before repeating effects.
4. Serve a fresh read only from an owner with valid authority or a replica
   proven to cover the required read position and consistency contract.
   A durable position can be ahead of the applied position. Wait, redirect
   or return unavailable. Expose an older snapshot only on explicit request.

The goal is zero loss of **acknowledged strict writes** after any one region
fails. The critical path includes at least one inter-region round trip and
remote persistence. Moving an owner closer reduces client routing time but
cannot remove that cost. Never switch a strict write to asynchronous mode
to meet a deadline.

**Example.** A owns a range. B has durable evidence through write 42 and C
only through 41. If A disappears, electing a Supervisor leader in C cannot
make 41 safe. Recovery must discover 42, obtain it from B and apply it before
serving current reads or accepting dependent writes. If coverage cannot be
established, leave the range unavailable. Requiring a majority to elect a
leader solves only the control-plane part of this problem.

Every permitted recovery quorum must intersect every possible successful
write set in surviving data or obtain equivalent durable proof. Verify this
across membership changes too. Fence the previous owner, including stale
clients and in-flight commits, before activating the successor in a higher
epoch. A returning owner catches up or is reseeded and verified as a replica.
Its return alone never transfers authority back.

Two data regions can preserve acknowledged data and still have to stop
strict writes when one is lost. A third witness can help elect a leader but
cannot hold the second copy. To continue strict writes after any one region
fails, provision independent voting capacity and sufficient eligible data
capacity in at least three regions. Check both conditions again after loss.

## Place partitions near their workload

Start with explicit policy. The operator defines permitted regions for
owners, copies, snapshots and recovery, minimum durability and any fixed
home. A preference can choose among legal placements only. Reject impossible
policies and expose why. A proposed precedence is database defaults, then
collection policy, then partition overrides. Descendants may narrow
residency or strengthen durability. Validate the effective policy before
moving any bytes.

Keep logical partition identity separate from physical ranges, replicas and
[time-series chunks](0086-hypertable-time-series-storage.md). For example,
a metrics collection could use the following routing hierarchy in pseudocode.

```text
LIST(source_region)       selects the permitted placement group
  RANGE(observed_at)      selects time windows within that group
    HASH(resource_id)     spreads active resources across ranges
      range ID            resolves to owner, epoch and eligible replicas
```

A region and time predicate prunes unrelated windows. An equality on the
resource also selects a bucket in each matching window. A filter on a
measurement value alone needs an index or a bounded scatter and merge.
Co-locate related records such as orders and payments by the same tenant
key and compatible boundaries. Retain the [cross-shard limits](0055-cluster-slot-map-and-cross-shard-operations.md)
when a request crosses ranges.

Count each logical partition once in global queries, even during a move.
Plan against a catalog version and restart or reconcile affected fragments
on change. A complete answer requires all fragments and the requested
snapshot semantics. Reject unsupported consistency or fan-out. An opt-in
partial dashboard must label omitted partitions and per-region freshness.

Only after manual moves are reliable should an advisor compare sustained
write origin, fresh-read demand, round-trip time, capacity, hot ranges,
cross-region bytes and migration cost. Simulate first. Require a persistent
benefit and a cooldown. Split a hot range where possible. Copy to an eligible
target, replay the tail, verify coverage, fence and switch epochs. Before
cutover the source remains authoritative. Afterwards, moving back requires
another verified transfer. Never let a single remote read move a tenant.

## Four workloads

### Regional telemetry

Keep database CPU, memory, allocated and used storage, ingress and egress
near the monitored database. Keep filesystem throughput and connection
delay near the regional filesystem. Partition by source region, time and
resource. Collect locally during a WAN outage if regional durability is
enough. Explicitly choose whether the loss of raw samples is acceptable.

For fleet totals, aggregate each source once over the same interval. Merge
sums and counts for a mean, and compatible histograms for percentiles.
Show a missing region as missing, never as zero. A dashboard can tolerate a
delayed window without changing the guarantees of a billing ledger.

### Agent memory

Route by organization and memory space. Independent spaces can have
different homes. Agents on two continents sharing one space use the same
logical keys and owner, with nearby read copies where policy permits.
Carry the last successful write position into the next retrieval. A nearby
vector index behind that position must catch up or the request must route
to a sufficiently current search path. Report when neither is possible.

Use a separate directory and regional usage aggregates to count active
organizations and requests worldwide. Deduplicate organizations that appear
in multiple regions. A single agent lookup should never search the fleet.

### Customer records and AI credits

A customer active mostly in São Paulo can have its account home there.
Route through a versioned directory. A cached account read must obey a
freshness bound, and a stale entitlement cannot authorize new grants.

Use one serialized allocation record per organization and billing window.
Issue disjoint grants with a stable grant ID and a fenced regional holder.
The holder atomically reserves the maximum charge before dispatch, then
settles actual usage once per request ID and releases the unused reservation.
Never allocate the same grant twice after failover.

**Invariant.** Settled charges plus outstanding rights, including reservations
and uncertain usage, never exceed the cap. With a cap of 100 and grants of
60 and 25, 15 remain free. Settling 40 from the first grant leaves 20 there.
Only after a verified return of that 20 does the free pool rise to 35.
Expiry stops new spending. It cannot prove that prior usage was zero.

Regional reservation avoids asking the global allocator on every request.
A debit requiring strict global finality still pays for remote durability.
Disconnected spending would need an explicit bounded-risk policy. Keep
uncertain amounts unavailable until reconciled. Pricing, payment eligibility
and reconciliation rules belong to the application.

### Offline industrial sensors

A device appends temperature, vibration and humidity to a bounded durable
journal. Identify a sample by tenant, device, stream, generation and sequence.
Persist the sequence across restarts. Assign a new generation on reset so
old receipts cannot erase new measurements. Use event time for analysis and
sequence for delivery.

On reconnect, authenticate the producer and receiver, resume from a durable
checkpoint and transmit bounded batches while sampling continues. Commit
the samples, deduplication state and contiguous checkpoint atomically. Reject
conflicting payloads for the same identity. Receiving 101 and 103 after 100
permits a receipt through 101. Once 102 arrives the receipt can advance to
103. A lost reply triggers replay without double counting.

Persist a matching receipt locally before reclaiming any covered segment.
Local eviction never deletes cloud history. Default to a durable cloud
receipt. A stream may explicitly transfer custody to a trusted, redundant
gateway that persists the backlog and assumes delivery responsibility.
Losing that site before upload can still lose data. An ordinary mesh peer
can forward batches but cannot authorize reclamation.

Cloud readers see the last contiguous position, last contact time and any
known gaps. They cannot edit the device's stream. If the only unsent copy
dies, those samples are lost. Reserve storage for recovery and receipts.
At capacity, expose backpressure and loss counters. Never silently overwrite
unacknowledged data. Any sampling reduction requires an explicit policy.

## Unresolved before implementation

- Select and prove the data commit and recovery protocol, including durable
  decision discovery, membership changes and the lifetime of retry records.
- Decide policy inheritance, the placement advisor's thresholds, read
  freshness bounds and whether automatic movement is ever enabled by default.
- Specify gateway custody, device reset and retirement, offline retention
  limits and the application policy for disconnected credit use.

Keep wire contracts in [the shared wire layer](0046-wire-file-crate-authority-boundary.md).
Reuse [browser sync constraints](0077-browser-shared-engine-and-opfs.md) and
the [experimental MCU storage profile](0083-mcu-storage-strategy.md). An
in-memory change feed cannot replace an offline journal.

## Design references

- Compare [Cassandra consistency levels](https://cassandra.apache.org/doc/latest/cassandra/architecture/dynamo.html)
  and [CockroachDB survival goals](https://www.cockroachlabs.com/docs/stable/multiregion-survival-goals)
  when specifying the difference between local and cross-region acknowledgement.
- Compare [ScyllaDB tablets](https://docs.scylladb.com/manual/stable/architecture/tablets.html)
  and [YugabyteDB row-level geo-partitioning](https://docs.yugabyte.com/stable/explore/multi-region-deployments/row-level-geo-partitioning/)
  when separating the unit of movement from the application's partition key.
- See [bounded counters](https://arxiv.org/abs/1503.09052) for distributing
  spending rights and [Couchbase Lite peer sync](https://docs.couchbase.com/couchbase-lite/current/objc/p2psync-websocket.html)
  for direct device synchronization. Custody and eviction still require a
  RedDB-specific agreement.
