# ADR 0086 — Hypertables and sealed time-series storage

Status: Native sealed scalar history and append-only row blocks are
implemented for paged checkpoint trees. Disk-backed dashboard scans can use
sealed timestamp bounds to skip decompression outside the requested window.

## Model

A hypertable partitions records by collection and event time. Its catalog
owns partition bounds, read pruning, and retention. A partition can contain
several independently readable blocks. Sealing a block and expiring a
partition have separate schedules.

A time-series collection gives those records a series identity and a sample
encoding. A Metrics collection adds Prometheus admission and query semantics
over that model. An append-only log hypertable uses the same partition
lifecycle with a different block layout for complete log events.

For a sealed metrics partition, store a directory keyed by series ID and
time range. Each stream restarts timestamp delta-of-delta and value XOR
at a block boundary. Keep the metric name and canonical labels in the series
catalog, with tenant and namespace enforced by the collection's access
rules. Keep each observed timestamp and the exact float bits. A flat reading,
a missing reading, a staleness marker, and a counter reset remain distinct.
SQL can join stable IDs to ordinary RedDB collections for dashboard names and
other mutable metadata.

For a shared hosted telemetry collection, the authenticated organization is
the tenant. A database identifier is a dimension inside that tenant. Store both
identities on the fact or in its series metadata. Enforce organization scope in
the runtime on scans, joins, and replica reads. A caller-supplied predicate
refines the result inside that scope. Use the same tenant boundary for retries
and for lookups of database names.

## WAL and publication

1. Validate and scope a write batch before publication. The normal durable
   RedDB commit path records accepted samples in the WAL and exposes them to
   reads through the committed tail. The configured durability mode determines
   when the server may acknowledge.
2. At checkpoint, seal a bounded prefix of committed writes. Persist the
   checksummed block and its series dictionary references before publishing a
   catalog entry with the block's commit boundary. Use commit position for
   that boundary because a late sample can have an old event timestamp.
3. A read pins one snapshot. It prunes the requested partitions and series
   ranges, reads the visible blocks and the committed tail, and includes each
   visible write once. It applies the same tenant and visibility rules on both
   paths. A failure before catalog publication leaves the prior representation
   and its replay available. Recovery loads the published catalog and replays
   commits beyond the published checkpoint.
4. Once the catalog and its blocks are durable and visible to recovery, older
   WAL ranges or superseded pages can be reclaimed subject to snapshots,
   replicas, and backup retention. Event-time expiration retires a partition
   through the catalog. Late writes must observe the same retention cutoff.

[ADR 0069](0069-columnar-analytics-projection.md) describes the separate
columnar projection. Native sealed scalar history uses the primary tree's
existing copy-on-write publication and reader retirement rules. The old root
and WAL remain available until the replacement catalog is durable.

## First Prometheus slice

The current `remote_write` path persists samples through RedDB's existing
durable bulk insert. The first slice keeps the wire endpoints and file format.
It stores the Prometheus staleness marker in the existing eight-byte float
field. Raw instant and range selectors omit the stale series until a later
sample, and counter functions and numeric rollups exclude markers from
arithmetic. Downsampled tiers remain numeric approximations.

The dashboard scan consumes visible samples directly and retains only its
matching output state. Unbounded ingest skips the history scan used by
cardinality admission. This slice establishes the raw sample and query
semantics for the sealed-block reader. The row store remains the durable
source for metrics.

## First sealed-block projection

Paged checkpoints can seal a bounded scalar collection into immutable RDCC
blocks. Each block contains one series, with nanosecond timestamps and
bit-exact floating-point readings. The series identity includes every tag,
and the read adapter applies the same tenant and namespace filters as the
row path. Physical entity IDs let a reader match samples after reopen and
preserve the source scan's tie-breaking order. Creator transaction IDs
preserve visibility.

The checkpoint groups new samples by series and daily event-time window.
It flushes the block pages before publishing their addresses and keeps the
previous immutable batches in the catalog. The reader walks the physical
source order and uses the sealed payload when a physical ID matches its
verified projection. It reads uncovered rows normally under the same MVCC
snapshot. A late arrival still has its own physical ID, even if its event
time falls in a window that already has sealed blocks.

The projection records exact physical membership. WAL byte offsets can be
reused after checkpoint, so a physical ID is used for payload substitution
and MVCC still determines visibility. An append outside the projected IDs
does not invalidate the existing blocks. Reopen or a changed source
generation triggers verification against the corresponding raw records.
If verification fails, the reader uses raw rows and a later seal can
rebuild the projection. This slice bounds the synchronous hybrid pass to
20,480 rows and retains up to four batches of 4,096 samples, with up to
512 samples per block. The raw rows are still the durable source.
Partition pruning and reclamation of covered raw records remain follow-on
storage changes.

Sealing flushes the block pages before publishing their catalog entry. If
the process stops before publication, readers recover the previous batches
and read any uncovered samples from durable rows. Once publication is durable,
reopen can verify and use the new batch. Replica base backups carry logical
rows and discard source pager addresses during restore. The replica can
answer queries from those rows and replay later samples from the logical WAL.

Metrics retention removes expired raw samples through the existing policy.
It then unpublishes each sealed batch containing an expired sample and queues
its pages for reuse through the normal checkpoint lifecycle. Unaffected batches stay
published. Queries read any surviving samples from a retired batch through
their durable rows, which can be sealed again at a later checkpoint.

At 10,000 series scraped every ten seconds, a day has 86.4 million samples.
At eight bytes each for timestamp and float, that is about 1.38 GB of logical
input before row overhead, labels, WAL, or indexes. Record actual allocated
bytes across checkpoint and expiry when implementing sealing. Keep the
functional fixture small. Check a gauge gap, a counter reset, and instant and
range queries across reopen.

## Native sealed scalar history

A paged checkpoint that builds a primary tree can pack up to eight consecutive
scalar samples from the same series and event day into one LZ4 block.
For interleaved RedDB remote-write metrics, adjacent samples on the same
event day can also share a block across metrics and histogram buckets.
They must have the same nonempty `__tenant_id`, `__namespace`,
`organization_id`, `database_id`, `environment`, `park` and `instance`.
Missing dimensions and interned series keep the original per-series grouping.
This compression key never participates in lookups or access control.

The native layout reuses the leaf's shared-value dictionary. The index still
stores each sample's physical key, with only a selector in its value cell.
The block stores the complete portable record for every selected sample,
including its MVCC state and exact float bits. Oversized records and groups
that do not save space keep their ordinary encoding.

The `metrics_scrape_space_and_roundtrip` test measures the growth of a
checkpointed `.rdb` relative to an empty checkpoint, excluding WAL and
replication. It checks every recovered point and caps growth at 192 bytes
per sample for its 64 scrapes of 48 histogram series. It reports HTTP
ingestion throughput and p95 separately from the final checkpoint.
Run `cargo test --locked --test grouped_analytics_metrics metrics_scrape -- --nocapture --test-threads=1`
locally. The versioned pre-commit hook runs this test for relevant paths
when `core.hooksPath` is set to `.githooks`. The manual performance gate
runs it in release mode. On a quiet runner, set `REDDB_METRICS_SCRAPE_MIN_SPS`
to an integer floor calibrated with repeated runs on that machine and build
profile to block a throughput regression.

The published root is authoritative. The regular page-retirement protocol
returns the replaced tree's pages to the allocator after a later publication
and after readers of that generation have released it. The old RDCC
projection remains readable for compatibility. Checkpoint no longer creates
a redundant RDCC projection for metrics. The runtime's
`compact_timeseries_history` operation rewrites an existing collection and
clears its legacy projection. The native format has a required reader
capability, so older binaries reject files that use it.

Logical backup and replication continue to exchange ordinary sample records.
The backup reads the published tree through the normal entity codec. A
restored replica can serve those records and replay newer logical writes
without the original file's page addresses.

## Native sealed append-only rows

Checkpoint tree builds can also use the same LZ4 frame for append-only SQL
collections. Each block preserves complete logical records, including raw
text, structured fields, and row visibility. The compactor keeps a run in one
tenant when the table declares `TENANT BY`. For a hypertable, it also keeps
the run in one declared event-time partition. Consecutive records that exceed
the block budget or fail to save space retain their ordinary encoding.

The shared log example uses a regular tenant-scoped append-only table.
`database_id` and the event timestamp remain ordinary SQL columns.
Authentication determines tenant visibility before and after compaction,
including on a replica. Compaction changes the physical representation.
Backups and the logical WAL still carry complete rows.

`compact_append_only_history` rewrites an existing paged collection to pack
eligible rows. Incrementally checkpointed tail writes can stay in ordinary
row form until a later full checkpoint or explicit compaction.

## Querying sealed time ranges

New packs can carry inclusive minimum and maximum event timestamps before
the LZ4 payload. Scalar packs use the native sample timestamp. A hypertable
pack names the declared time column and records its integer nanosecond
bounds. If the bounds add too much overhead, a smaller pack without bounds
can still be used. The new reader capability covers only files that emit
packs with bounds. Existing packs without bounds remain readable.

Disk-backed Prometheus selectors pass their evaluation span, including
lookback when relevant. SQL uses the bound time predicate for supported
integer comparisons on the registered hypertable's time column. The scanner checks the
bounds before decoding cold durable rows. It still applies exact query
predicates and visibility to the overlapping rows and checks the resident
tail. Page access and the logical WAL protocol are unchanged. Tables without
a declared time axis and fully resident reads follow their usual scan paths.
For count scans that expose physical metrics, `EXPLAIN ANALYZE` reports
`sealed_rows_pruned` and `sealed_block_decompressions`. A time-bounded
scan keeps its last expanded block while consecutive records share the
compressed payload. It still checks each record's visibility and predicate.

## Operational errors

Keep client validation errors actionable and bounded in scope, with the sample
timestamp when it identifies a bad value. Aggregate predictable rejections in
metrics. For an unexpected HTTP 500 on ingestion, give operators one structured
event with the operation, status, request byte count, and error. Return a short
explanation to the client and keep sample bodies and labels out of the log
event. A raw log hypertable can use the same partition lifecycle to retain and
query those events.

## Cluster 2D Space×Time Sharding & Cold-Tier Erasure Archival

In multi-writer sharded clusters (`LiveClusterCoordinator`), hypertables avoid
timestamp-only write hotspots by combining horizontal hash sharding on the space
dimension (`CREATE HYPERTABLE ... TIME_COLUMN <ts> CHUNK_INTERVAL '...'
PARTITION BY HASH (<space_col>)`) with local event-time chunking and pruning on
every owning node:

- **Multi-writer ingestion:** concurrent telemetry batches fan out across all
  cluster range owners by hashing the space key (e.g. `tenant_id` or `db_id`)
  into the 16,384-slot map, replicating per-range deltas to `RF-1` hot mirrors
  via coalesced binary + zstd (`RDCB`) batches.
- **Distributed metrics aggregations:** `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`,
  `GROUP BY`, `ORDER BY`, `OFFSET`, and `LIMIT` execute as two-phase
  partial-state queries across range owners (applying local time-chunk pruning
  on each node and merging exact partial states at the coordinator with zero
  RF=3 double-counting).
- **Cold-tier Reed-Solomon `k+m` archival:** immutable sealed ranges can be
  archived into `GF(2^8)` systematic Cauchy Reed-Solomon shards (`2+1`, `4+2`,
  etc.) via `POST /cluster/range/backup` (`crates/reddb-server/src/cluster/erasure.rs`),
  cutting cold storage amplification from `3.0x` (RF=3) to `1.5x` while
  surviving up to `m` simultaneous node losses or silent on-disk shard bit-rot
  (detected via per-shard CRC32) and restoring via `ArchivedRangeReplica`
  (`POST /cluster/range/restore`).
