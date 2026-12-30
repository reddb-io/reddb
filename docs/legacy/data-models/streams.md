# Durable Streams

RedDB ships three distinct event-flow primitives. The boundary
between them is intentional — collapsing them into one overloaded
abstraction would force users to opt out of behavior they didn't
ask for. See
[ADR 0028](../../../.red/adr/0028-live-queue-notification-stream-boundaries.md)
and
[ADR 0090](../../../.red/adr/0090-durable-streams-architecture.md)
for the architectural rationale.

| Primitive                  | Replay | ACK / DLQ | Consumer offsets | Per-message state              | Typical use                                  |
| -------------------------- | :----: | :-------: | :--------------: | ------------------------------ | -------------------------------------------- |
| **Queue**                  |   N    |     Y     |        N         | Pending delivery, ACK, retries | Work distribution, durable jobs              |
| **Durable stream**         |   Y    |     N     |        Y         | Partitioned append-only log    | Event sourcing, continuous pipelines, CDC    |
| **Ephemeral notification** |   N    |     N     |        N         | None — fire and forget         | Live UI hints, "deployed", "config reloaded" |

Durable streams unify RedDB's `CollectionModel::Stream` (ADR 0087) with a
WAL-persisted, replicated, multi-partition log engine (ADR 0090 / issue #2344):

- **Partitioned monotonic offsets** (`1..N` per partition) that survive restarts and
  are never renumbered by retention or log compaction.
- **Kafka `read_committed` visibility-order guarantee (LSO fence)**: concurrent
  writers and explicit `BEGIN ... COMMIT` / `ROLLBACK` transactions can never
  expose offset `N+1` while offset `N` is still uncommitted.
- **Universal typed payloads**: stream vectors (`VECTOR(...)`), raw binary blobs
  (`X'...'` / `BLOB('...')` / RedWire binary frames), structured SQL table rows
  (`INSERT INTO <stream>`), JSON objects, strings, or primitives.
- **Continuous consumer groups**: cooperative partition leasing across multiple
  consumers, durable monotonic offset commits, `AUTO_COMMIT`, `SEEK` replay
  (`EARLIEST`, `LATEST`, `OFFSET`, `TIMESTAMP`), live `WAIT` tailing, and
  RedWire credit-based push-prefetch streaming (`StreamSubscribe`).
- **Retention, compaction, idempotency, and atomic CDC**: `RETENTION`, `MAX_EVENTS`,
  `MAX_BYTES`, `CLEANUP COMPACT` / `COMPACT_DELETE`, producer `DEDUP`, and
  `WITH EVENTS ... TARGET STREAM <name>`.

## Creating and Configuring Streams

```sql
-- Dedicated DDL (partitions default to 1, max 1024; monotonically growable via ALTER STREAM)
CREATE STREAM order_events
    PARTITIONS 4
    RETENTION 7 d
    MAX_EVENTS 1000000
    MAX_BYTES 512 MB
    CLEANUP COMPACT_DELETE
    DEDUP_WINDOW 5 m
    DESCRIPTION 'Canonical order lifecycle stream';

-- Polymorphic ADR 0087 syntax creates the exact same CollectionModel::Stream contract
CREATE COLLECTION app_events KIND stream;

-- Scale partitions up or update policies online (partition shrinking is rejected)
ALTER STREAM order_events SET PARTITIONS 8 RETENTION 14 d;
ALTER STREAM order_events UNSET MAX_EVENTS;

SHOW STREAMS;
TRUNCATE STREAM order_events;
DROP STREAM IF EXISTS order_events;
```

Streams are unconditionally `append_only`: `UPDATE`, `DELETE`, and
`ALTER TABLE ... SET APPEND_ONLY = false` are rejected.

## Appending Any Payload Type

```sql
-- JSON / text with key-hashed partition routing, headers, and idempotent DEDUP
STREAM APPEND order_events
    KEY 'ord-42'
    HEADERS '{"trace":"t1"}'
    DEDUP 'req-42'
    '{"status":"placed","total":99.5}';

-- Atomic multi-entry batch (one WAL commit)
STREAM APPEND BATCH order_events (
    KEY 'ord-42' '{"status":"paid"}',
    PARTITION 2 '{"status":"shipped"}'
);

-- Vector stream (e.g. live embedding pipeline)
CREATE STREAM emb_stream PARTITIONS 4;
STREAM APPEND emb_stream KEY 'doc-1' VECTOR(0.1, 0.25, -0.5);

-- Raw binary / blob stream (e.g. media chunks, telemetry frames)
CREATE STREAM bin_stream;
STREAM APPEND bin_stream X'DEADBEEF';
STREAM APPEND bin_stream BLOB('01020304');

-- Structured table-row stream via ordinary SQL INSERT (also allocates offsets & wakes live readers)
INSERT INTO order_events (key, order_id, total) VALUES ('ord-43', 43, 120.0);
SELECT offset, partition, key, payload FROM order_events ORDER BY offset ASC;
```

## Reading, Live Tailing, Consumer Groups, and Replay

```sql
-- Direct offset / timestamp range reads (pure read — never consumes or deletes)
STREAM READ order_events PARTITION 0 FROM 1 LIMIT 100 MAX_BYTES 1 MB;
STREAM READ order_events FROM TIMESTAMP 1700000000000 LIMIT 50;

-- Consumer groups with cooperative partition assignment and live WAIT tailing
STREAM GROUP CREATE order_events billing FROM EARLIEST;
STREAM READ order_events GROUP billing CONSUMER worker_1 LIMIT 100 WAIT 5 s;
STREAM READ order_events GROUP billing CONSUMER worker_2 LIMIT 100 WAIT 5 s;

-- Monotonic durable commit (stale retries never rewind; SAVE OFFSET alias supported)
STREAM COMMIT OFFSET order_events GROUP billing PARTITION 0 OFFSET 42;
STREAM GET OFFSET order_events GROUP billing;

-- Instant replay / skip via SEEK
STREAM SEEK order_events GROUP billing TO EARLIEST;
STREAM SEEK order_events GROUP billing PARTITION 0 TO OFFSET 10;
STREAM SEEK order_events GROUP billing TO TIMESTAMP 1700000000000;
STREAM GROUP DROP order_events billing;
```

## Retention, Compaction, and Manual Trimming

```sql
STREAM TRIM order_events PARTITION 0 MIN_OFFSET 1000;
STREAM TRIM order_events MAX_EVENTS 50000;
STREAM TRIM order_events MAX_BYTES 128 MB;
STREAM TRIM order_events COMPACT;
STREAM LEN order_events;
```

Retention and compaction never renumber surviving offsets. If retention advances
past a slow consumer group's `committed_offset`, the next read begins at the
new `head_offset` and `red.stream_groups.expired_gap` /
`reddb_stream_consumer_expired_gap` immediately reports the exact number of
skipped events.

## Transactional Materialized CDC (`WITH EVENTS ... TARGET STREAM`)

Mirror any table's `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, and `DROP` events
atomically into a durable stream inside the same transaction:

```sql
CREATE TABLE orders (id INT PRIMARY KEY, status TEXT)
    WITH EVENTS (INSERT, UPDATE, DELETE) TARGET STREAM orders_cdc;

-- Commit exposes both the row and the CDC stream record; rollback aborts both.
BEGIN;
INSERT INTO orders (id, status) VALUES (1, 'placed');
COMMIT;

STREAM READ orders_cdc FROM 1 LIMIT 10;
```

## Introspection and Prometheus Metrics

Three virtual tables under the `red` schema expose live stream metadata and lag:

- `red.streams` — stream config (`partitions`, `cleanup_policy`, `max_events`, `max_bytes`, `retention_ms`, `dedup_window_ms`) and aggregate `event_count` / `bytes_estimated`.
- `red.stream_partitions` — per-partition `head_offset`, `tail_offset`, `last_stable_offset`, `event_count`, `bytes_estimated`, and timestamp bounds.
- `red.stream_groups` — per-`(stream, group_name, partition)` `committed_offset`, `last_stable_offset`, `lag`, `expired_gap`, and active `owner_consumer`.

Prometheus `/metrics` exports `reddb_stream_appends_total`,
`reddb_stream_append_bytes_total`, `reddb_stream_reads_total`,
`reddb_stream_dedup_hits_total`, `reddb_stream_retention_trimmed_total`,
`reddb_stream_compacted_total`, `reddb_stream_wait_active`,
`reddb_stream_consumer_lag`, and `reddb_stream_consumer_expired_gap`.

## RedWire Express Binary Streaming

For Kafka-class throughput and zero-polling continuous delivery, RedWire
advertises `FEATURE_DURABLE_STREAM` (`0x0000_0040`) with five parser-bypass
binary opcodes (`0x37..=0x3B`):

- `StreamAppend` (`0x37`) — binary single/batch append carrying native `Null`,
  `Text`, `Bytes` (raw binary), `Json`, `Vector` (`f32`), `Integer`, `Float`,
  and `Bool` payloads.
- `StreamFetch` (`0x38`) — binary range fetch with optional `WAIT` and `AUTO_COMMIT`.
- `StreamCommitOffset` (`0x39`) — binary monotonic commit with optional credit refill.
- `StreamSubscribe` (`0x3A`) / `StreamEventPush` (`0x3B`) — persistent
  credit-paced (or firehose) server-push subscription over a multiplexed
  `stream_id`, cancelled cleanly via `StreamCancel`.

## Transport Availability

All durable stream DDL and `STREAM *` SQL commands are live across HTTP,
RedWire, gRPC, and Postgres-wire. Express binary `StreamAppend`, `StreamFetch`,
`StreamCommitOffset`, and push-prefetch `StreamSubscribe` are live over RedWire.
See [Event Workflow](event-workflow.md#transport-availability) for the full matrix.
