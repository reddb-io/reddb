# ADR 0090 — Durable Streams Architecture (Kafka-Grade Event Streaming)

Status: accepted
Date: 2026-12-29

## Context

ADR 0028 drew a sharp boundary between RedDB's three event-flow primitives:

- **Queue** (`CollectionModel::Queue`): work distribution with pending delivery state,
  ACK/NACK, retry delays, and DLQ.
- **Durable stream** (`CollectionModel::Stream`): append-only, replayable event log with
  engine-assigned monotonic offsets, consumer groups, and retention/compaction.
- **Ephemeral notification**: fire-and-forget live signal with no replay state.

ADR 0087 elevated `CollectionModel::Stream` to one of RedDB's 8 core collection models,
while issue #721 left a prototype in-memory `StreamRegistry` (`crates/reddb-server/src/streams.rs`)
that was never persisted to WAL/disk or exposed over SQL or any wire transport. As a
result, `Stream` had no SQL parser (`CREATE STREAM`, `STREAM APPEND`, `STREAM READ`,
`STREAM COMMIT OFFSET`, `STREAM SEEK`, `SHOW STREAMS`) and no persistent offset/consumer
engine, despite being advertised as a core collection model (issue #2344).

To make RedDB a true single-binary alternative to Apache Kafka, Redpanda, NATS JetStream,
and Redis Streams — while keeping RedDB's transactional ACID, SQL queryability, and
multi-model composition advantages — Durable Streams must provide first-class partitioned
logs, strict visibility-order guarantees, consumer groups with saved offsets and lag
visibility, live tailing, retention/compaction, producer idempotency, atomic table CDC,
and parser-bypass binary wire throughput.

## Decision

Unify `CollectionModel::Stream` into a single WAL-persisted, replicated, partitioned
append-only log engine exposed across SQL, RedWire binary protocol, HTTP, gRPC, and
Postgres-wire.

### 1. Data Model & Configuration (`StreamConfig` on `CollectionContract`)

Every `CollectionModel::Stream` collection carries a durable `StreamConfig` on
`CollectionContract` (defaulting cleanly on older sidecars so zero legacy databases break):

- `partitions: u32` — number of ordered partitions (`1..=1024`, default `1`). Partition
  count may only increase via `ALTER STREAM ... SET PARTITIONS <n>` (matching Kafka's
  invariant so existing offsets and key histories stay intact).
- `max_events: Option<u64>` — per-partition retention cap by event count.
- `max_bytes: Option<u64>` — per-partition retention cap by estimated payload bytes.
- `cleanup_policy: StreamCleanupPolicy` — `Delete` (default), `Compact` (retain latest
  record per non-null `key`), or `CompactDelete` (both time/size/count retention and key
  compaction).
- `dedup_window_ms: Option<u64>` — producer idempotency window for `DEDUP '<key>'`
  retries; duplicate appends within the window return the original `(partition, offset)`
  without duplicating records.
- Time retention continues to use `CollectionContract::retention_duration_ms`
  (`RETENTION <duration>`), and streams remain unconditionally `append_only = true`
  (`ALTER TABLE/COLLECTION ... SET APPEND_ONLY = false` is rejected on streams).

`CREATE STREAM [IF NOT EXISTS] <name> ...` and `CREATE COLLECTION [IF NOT EXISTS] <name>
KIND stream` construct the exact same `CollectionModel::Stream` contract.

### 2. Partition Routing & Monotonic Offset Assignment

Each stream record stores canonical fields inside the collection's durable `TableRow`
entities so both offset-oriented `STREAM READ` and relational `SELECT ... FROM <stream>`
operate over the exact same committed data:

- `offset: u64` — engine-assigned, strictly monotonic 1-based sequence within
  `(stream, partition)`. Offset `0` is the reserved "no progress yet" sentinel. Retained
  offsets are never renumbered when retention trims the head or compaction removes
  superseded keys.
- `partition: u32` — explicit `PARTITION <p>`, deterministic `blake3(key) % partitions`
  when `KEY` is provided (guaranteeing strict per-key FIFO ordering), or round-robin
  across partitions for keyless appends.
- `timestamp_ms: u64` — event/append timestamp in Unix milliseconds (also mirrored onto
  `created_at` so existing retention filtering and SQL time queries stay consistent).
- `key: Option<String>` — optional partition/compaction/CDC identity key.
- `headers: Option<Json>` — optional key-value headers (tracing, schema/event metadata).
- `payload: Value` — event payload (Text, JSON, bytes, or structured value).

Ordinary SQL `INSERT INTO <stream>` also allocates `(partition = 0, offset = next_offset)`
so SQL inserts and `STREAM APPEND` share one monotonic offset space.

### 3. Pinned Visibility-Order Guarantee (`read_committed` Last Stable Offset)

Offset-cursor consumers read `[cursor + 1 .. LSO]` and commit their cursor. If a reader
ever observes offset `N + 1` while offset `N` is still uncommitted in an open transaction,
committing `N + 1` would permanently skip `N` once `N` commits.

RedDB enforces Kafka-equivalent `read_committed` **Last Stable Offset (LSO)** isolation:

1. Every append allocates its monotonic `offset` under a per-`(stream, partition)` mutex
   and registers `(offset, xid_or_inflight_id)` in that partition's active-uncommitted
   `BTreeSet<(u64, u64)>` before releasing the mutex.
2. `last_stable_offset(stream, partition)` is defined as:
   - `min_active_offset - 1` when at least one uncommitted/in-flight append is open on
     that partition;
   - `tail_offset` otherwise.
3. All stream reads (`STREAM READ`, RedWire `StreamFetch`/`StreamSubscribe`) clamp their
   readable upper bound to `<= last_stable_offset` and apply standard MVCC visibility.
4. On autocommit completion or explicit `COMMIT`, the transaction's entries are removed
   from the active set **after** rows are visible in the store, advancing LSO and waking
   `StreamWaitRegistry` waiters.
5. On explicit `ROLLBACK` (or error abort), the transaction's entries are removed from the
   active set; MVCC hides the aborted row, LSO advances past the aborted offset, and
   waiters wake without ever exposing uncommitted data or wedging the partition.
6. On crash recovery, all uncommitted transactions abort automatically and partition
   `head_offset` / `tail_offset` reconstruct directly from the durable paged index.

### 4. Durable Storage Layout & Indexing

Phase 1 (this ADR's initial delivery) builds on `UnifiedStore` so durable streams inherit
WAL group commit, checkpointing, crash recovery, primary-replica binary WAL streaming,
RF=3 cluster replication, MVCC, RBAC/IAM, and WASM compatibility with zero `.rdb` format
breakage:

- Per-stream durable paged B-Tree secondary indexes (`stream_storage_index.rs`):
  - `\0reddb/stream-offset-v1`: `(partition_be32, offset_be64) -> EntityId` for
    `O(log N + K)` range reads, `O(log N)` head/tail lookup, and ordered prefix trimming.
  - `\0reddb/stream-timestamp-v1`: `(partition_be32, timestamp_ms_be64, offset_be64) ->
    EntityId` for `O(log N)` timestamp seek (`FROM TIMESTAMP` / `SEEK TO TIMESTAMP`).
  - `\0reddb/stream-key-v1`: `(partition_be32, key_sha256, offset_be64) -> EntityId` for
    log compaction (`CLEANUP COMPACT`).
- Durable system metadata collection `red.stream.meta` (mirroring `red.queue.meta`):
  - Consumer group committed offsets: `(stream, group, partition) -> committed_offset`.
  - Producer dedup records: `(stream, partition, dedup_key) -> (offset, expires_at_ms)`.
  - Consumer group member leases for cooperative multi-consumer partition assignment.

A later performance slice can seal cold offset prefixes into immutable compressed
`AppendOnlySegment` files (ADR 0086 / `reddb-file/src/append_only_segment`) behind the
exact same public SQL, wire, and index contracts.

### 5. Consumer Groups, Monotonic Offsets, Seek, and Live Tailing

- **Monotonic offset commit (`STREAM COMMIT OFFSET` / `STREAM SAVE OFFSET`)**: if
  `offset <= committed_offset`, the call is an idempotent no-op returning the existing
  `committed_offset`. Retried or out-of-order acks can never rewind progress.
- **Explicit seek (`STREAM SEEK ... TO <offset|EARLIEST|LATEST|TIMESTAMP ms>`)**:
  deliberately distinct from commit so operators can intentionally replay or skip ahead.
- **Cooperative partition assignment**: when multiple consumers pass `GROUP <g> CONSUMER
  <c>` without an explicit `PARTITION`, active leased members deterministically partition
  `0..P-1` round-robin so horizontal consumer scaling works out of the box.
- **Live tailing (`WAIT <duration>`)**: `StreamWaitRegistry` mirrors `QueueWaitRegistry`
  with generation-counted `Condvar` + `tokio::sync::Notify`, bounded by
  `stream.max_wait_ms` (default 60s), lost-wake-free, and cancelled on server shutdown.

### 6. Atomic Transactional CDC (`WITH EVENTS ... TARGET STREAM`)

`SubscriptionDescriptor` adds `target_kind: SubscriptionTargetKind` (`Queue` default |
`Stream`). `WITH EVENTS (...) TARGET STREAM <name>` routes table `INSERT`/`UPDATE`/`DELETE`
mutations into the target durable stream inside the same atomic store WAL `TxCommitBatch`
(ADR 0015), populating `key` with the source row key, `headers` with event metadata, and
`payload` with the CDC envelope.

### 7. Introspection & Telemetry

- `SHOW STREAMS` -> `SELECT * FROM red.streams`
- `red.streams`: stream-level config, offsets, total events, and active group count.
- `red.stream_partitions`: per-`(stream, partition)` `head_offset`, `tail_offset`,
  `last_stable_offset`, `event_count`, `bytes_estimated`, oldest/newest timestamps.
- `red.stream_groups`: per-`(stream, group, partition)` `committed_offset`, `head_offset`,
  `tail_offset`, `last_stable_offset`, `lag`, `expired_gap`, `owner_consumer`.
- Prometheus `/metrics`: `reddb_stream_appends_total`, `reddb_stream_append_bytes_total`,
  `reddb_stream_reads_total`, `reddb_stream_consumer_lag`,
  `reddb_stream_retention_trimmed_total`, `reddb_stream_wait_active`.

### 8. Performance Sketch (STYLE.md §6)

Back-of-the-envelope budget for a single partition on NVMe + 10 GbE:

- **Disk (WAL)**: 1,000 events × 256 B = 256 KiB per batch; one group-commit WAL fsync
  (~1–2 ms) yields ~500k–1M events/s aggregate across batched writers (~125–250 MB/s,
  well within NVMe sequential write bandwidth of ~2–5 GB/s).
- **Network (RedWire binary `StreamAppend` / `StreamFetch` / `StreamSubscribe`)**:
  16 B frame header + ~24 B per-record binary header + payload; 256 KiB batch over 10 GbE
  takes ~0.2 ms wire transfer with zero SQL parsing and credit-based server push (zero
  polling RTTs on tail reads).
- **Memory**: `O(partitions)` for offset/LSO state (~128 B per active partition) +
  `O(active_tx_appends)` for open transactional offsets + bounded `MAX_BYTES` per fetch
  (default cap 16 MiB matching RedWire `MAX_FRAME_SIZE`).
- **CPU**: `blake3` partition hash (~30 ns per 32 B key), secondary B-Tree prefix seek
  (`O(log N)` ~1–2 µs per batch read, amortized across `LIMIT` rows).

## Consequences

- `Stream` becomes a genuine, durable, replicated, Kafka-grade event-streaming model
  across SQL, RedWire binary protocol, HTTP, gRPC, and Postgres-wire.
- Existing `CREATE COLLECTION <name> KIND stream`, `INSERT`, `SELECT`, and
  `ALTER COLLECTION ... SET RETENTION` callers stay 100% backwards-compatible.
- The dead in-memory `StreamRegistry` is superseded by the WAL-backed runtime engine
  while keeping its unit-tested Rust helper types intact for compatibility.
