# Hypertables

Hypertables are time-range-partitioned tables. A single logical
collection automatically splits writes into child chunks covering a
fixed time interval; queries that filter by the time column see the
partition pruner eliminate chunks that cannot match.

> [!WARNING]
> **Only `RETENTION` deletes old rows automatically.** The `TTL` of a hypertable and
> `HYPERTABLE_DROP_CHUNKS_BEFORE` leave all rows stored. See
> [how to delete old rows](./partition-ttl.md#delete-old-rows-from-a-hypertable).

This is the same model TimescaleDB popularised. RedDB's
implementation reuses the existing `TimeSeriesChunk` physical layer
(Delta-of-Delta timestamps + XOR values + T64 integer bit-packing +
optional zstd) — the hypertable layer sits on top as a router and
catalog.

## Mental model

A hypertable is the logical name you query. Behind it, writes fan
out into fixed-width child chunks:

```text
  CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1d';

  INSERT ts=…-03-01T00 → chunk metrics:2026-03-01
  INSERT ts=…-03-01T05 → chunk metrics:2026-03-01
  INSERT ts=…-03-02T01 → chunk metrics:2026-03-02   ← auto-allocated
  INSERT ts=…-03-02T23 → chunk metrics:2026-03-02
  INSERT ts=…-03-04T10 → chunk metrics:2026-03-04   ← auto-allocated

  SELECT … WHERE ts BETWEEN 2026-03-02 AND 2026-03-02T23
    → planner prunes to {metrics:2026-03-02}, skips the other two
```

The chunk width is the tuning knob. Too small and you pay bookkeeping
overhead per chunk; too large and pruning stops giving you wins.
Start with the window your dashboard queries typically cover (one day
for operational metrics, one hour for high-cardinality telemetry) and
measure. `CHUNK_INTERVAL` can be changed for new chunks later, but
existing chunks keep their original width.

## Declaration

```sql
CREATE HYPERTABLE metrics
  TIME_COLUMN ts
  CHUNK_INTERVAL '1d';
```

`TIME_COLUMN` names the column carrying the nanosecond timestamp
axis. `CHUNK_INTERVAL` accepts any duration the retention grammar
understands (`30s`, `5m`, `1h`, `1d`, …). Add `RETENTION 90 d` to delete each row
90 days after its insertion. An optional `TTL` removes
expired chunks from the list of chunks, but
[doesn't delete their rows](./partition-ttl.md#what-a-ttl-on-a-hypertable-does).

### Introspection and pruning

```sql
-- List every registered hypertable.
SELECT LIST_HYPERTABLES();
-- => ['metrics', 'events']

-- Ask the pruner which chunks overlap a window — exactly what the
-- planner consults before a scan.
SELECT HYPERTABLE_PRUNE_CHUNKS('metrics', lo_ns, hi_ns);
-- => ['metrics:1700000000000000000']  -- one chunk in the window

-- Remove the hypertable (clears the registry + drops the backing
-- collection). Registered continuous aggregates on top are dropped
-- separately.
DROP HYPERTABLE metrics;
```

On a server with login, `HYPERTABLE_SHOW_CHUNKS`, `HYPERTABLE_GET_TTL`,
`HYPERTABLE_CHUNKS_EXPIRING_WITHIN` and `HYPERTABLE_PRUNE_CHUNKS` need `SELECT`
on the hypertable. `LIST_HYPERTABLES` leaves out the ones the user can't
`SELECT`.

### Sample fields

Declare the time column and chunk interval when you create the hypertable.
Supply the remaining fields on insert. The hypertable owns the collection
name, so start with an unused name.

```sql
CREATE HYPERTABLE host_samples TIME_COLUMN ts CHUNK_INTERVAL '1d';
INSERT INTO host_samples (ts, host, value)
VALUES (1714000000000000000, 'api-1', 0.42);
```

## Columnar storage

Hypertables are automatically eligible for **columnar** analytical storage.
Once a chunk crosses the configured projection size floor, sealed chunks are
written in the column-major [RDCC format](../engine/columnar-chunk-format.md)
instead of the row form — per-column codecs plus a sparse min/max granule
index and a per-granule bloom skip index, so analytical scans over sealed
history prune and decode only the data they need.

```sql
CREATE HYPERTABLE cpu
  TIME_COLUMN ts
  CHUNK_INTERVAL '1h';

-- Storage-sensitive collections can opt out.
CREATE HYPERTABLE cpu_recent
  TIME_COLUMN ts
  CHUNK_INTERVAL '1h'
  NO COLUMNAR;
```

The retired `COLUMNAR` keyword is rejected at parse time. Plain
`CREATE HYPERTABLE` uses the automatic projection posture; `NO COLUMNAR` is
the per-collection escape hatch. Open chunks ingest identically to the row
engine, and under-floor chunks remain row-backed until they grow. See
[Time-Series → When to use columnar vs row](./timeseries.md#when-to-use-columnar-vs-row)
for the decision note.

## API

| Statement                                     | Behaviour |
|-----------------------------------------------|-----------|
| `INSERT INTO metrics VALUES (...)`           | Router sends the row to the chunk whose `[start, start+interval)` contains `ts`. Chunks are allocated on first write. |
| `SELECT ... FROM metrics WHERE ts >= X AND ts < Y` | Planner invokes the partition pruner to skip chunks whose bounds fall outside `[X, Y)`. |
| `SELECT HYPERTABLE_SHOW_CHUNKS('metrics')`    | Lists the chunks. |
| `DROP TABLE metrics`                          | Removes the spec and every child chunk. |

## Old rows and summaries

* [Expiry and retention](./partition-ttl.md) — how to delete old rows.
* [Continuous aggregates](./continuous-aggregates.md) — incremental
  summaries that read only new chunks on each refresh.

## When to use a hypertable vs alternatives

| Use case | Model |
|----------|-------|
| Pure time-ordered metrics, need downsampling | `CREATE TIMESERIES` (existing simpler surface) |
| Wide fact rows indexed by time, mix of TEXT/JSON/numeric | `CREATE HYPERTABLE` |
| Unstructured high-volume events with no time axis | Log Collections |
| Classic relational rows you still need UPDATE on | `CREATE TABLE` |

Hypertables are **automatically append-only**: `UPDATE` and `DELETE`
are refused. To delete old rows,
[turn that off for the time of the `DELETE`](./partition-ttl.md#delete-old-rows-from-a-hypertable).

## Performance notes

* Chunk enumeration scans the hypertable chunk registry, then SELECT
  planning prunes non-overlapping chunks from the persisted `ChunkMeta`
  time bounds before reading chunk data.
* Each chunk compresses independently. The auto-selector picks
  `DeltaOfDelta` for monotonic timestamps, `T64` for narrow-range
  integers, `Raw + zstd` otherwise.

## Caveats (sprint 1 scope)

* The functions `show_chunks` and `drop_chunks` don't exist. Use
  `HYPERTABLE_SHOW_CHUNKS` to list the chunks.
* Multi-column partition keys (space + time) aren't supported yet;
  single-column `time` only. Space dimensions belong to follow-up
  work.
