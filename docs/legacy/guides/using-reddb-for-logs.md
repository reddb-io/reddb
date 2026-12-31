# Using RedDB for Logs

> **TL;DR** — RedDB is a serious log store if you want logs + metrics +
> traces + semantic search in **one SQL-native engine**. This guide
> walks you from schema design → ingest → dashboards → retention →
> multi-model correlation, with honest notes on where we win vs
> Loki / Elasticsearch / ClickHouse and where we don't yet.

---

## Why RedDB for logs?

Most stacks glue together:

| Need                          | Typical system |
|-------------------------------|---------------|
| Raw ingest                    | Loki / Fluentd / Vector |
| SQL analytics on logs         | ClickHouse / BigQuery |
| Full-text / fuzzy search      | Elasticsearch / OpenSearch |
| Metrics + dashboards          | Prometheus + Grafana |
| Traces                        | Jaeger / Tempo |
| Anomaly / classification      | Python pipelines |

RedDB collapses those into one engine with **one SQL surface**:

* Append-only tables + hypertables → ingest path
* Materialized views for dashboards refreshed on a schedule
* `APPROX_PERCENTILE` for tail latency and `SUM(CASE ... END)` for error counts
* Vector + hybrid search → semantic log search (`"logs parecidos
  com este incidente"`)
* Graph store → trace / span traversal
* ML classifier + semantic cache → anomaly / classification
  over logs without leaving the DB

You don't have to use everything — start with tables + codecs + MVs;
the rest is available when you need it.

---

## 1. Pick the right model

RedDB has three append-flavoured models; pick based on shape:

| If the log is…                                      | Use |
|-----------------------------------------------------|-----|
| Free-form JSON / text, millions of lines/s, no SQL  | **Log Collections** (`POST /logs/{name}/append`) |
| Typed rows (status, latency, service, user_id)      | **`CREATE TABLE ... APPEND ONLY`** |
| Has a dominant time axis + need time_bucket         | **`CREATE HYPERTABLE`** |

**Rule of thumb**: use **hypertables** for anything you'd put in
Prometheus / Timescale / Influx — that's 80% of log workloads. Use
**log collections** only when you can't enforce a schema at write time.

---

## 2. A realistic schema

### Shared log table for multiple organizations

Install [the shared log schema](../../../crates/reddb-server/examples/shared-logs.sql) on the
primary as an administrator. It uses a regular append-only table with
`TENANT BY (organization_id)`. Give each organization credentials scoped
to its tenant. SQL inserts can omit `organization_id` because RedDB fills
it from the authenticated tenant. `database_id` is a dimension within an
organization and can have the same value in different organizations.

```sql
INSERT INTO shared_logs (database_id, ts_ns, message)
VALUES ('db-42', 1767225600000000000, 'checkpoint completed');

SELECT ts_ns, database_id, message
FROM shared_logs
WHERE database_id = 'db-42' AND ts_ns >= 1767225600000000000
ORDER BY ts_ns DESC LIMIT 100;
```

Queries using tenant-scoped credentials also stay within the organization
when the caller omits `WHERE`. The timestamp and payload columns belong to
this example. Other applications choose their own columns.

Current primaries replicate `CREATE TABLE ... TENANT BY` before subsequent
log rows. A running replica installs the table and its tenant policy during
replay, and a base backup taken after creation includes both. Upgrade
replicas before creating shared tables on an upgraded primary. Older
replicas stop replay when they encounter the new catalog record.

For a table created on a primary that did not replicate this DDL, serve
tenant traffic for the table on the primary until each replica restores a
backup containing the policy. Verify reads with tenant-scoped credentials
before enabling replica routing. This covers table creation. Changes to
tenancy on existing tables still require a base backup with the new policy.

### HTTP access logs

Create one collection for HTTP requests. Record `ts` as Unix nanoseconds.
The `bucket` field is the start of the five-minute interval used in the
dashboard below. Include it in each write that feeds the chart.

```sql
CREATE HYPERTABLE access_log TIME_COLUMN ts CHUNK_INTERVAL '1d';
INSERT INTO access_log (ts, bucket, service, status, "path", latency_ms) VALUES
  (1714000000000000000, 1713999900000000000, 'api', 200, '/health', 3),
  (1714000000100000000, 1713999900000000000, 'api', 500, '/checkout', 842);
```

The example uses fixed times for clarity. Use current timestamps in a live
pipeline.

Indexes worth declaring now:

```sql
CREATE INDEX access_log_service_ts  ON access_log (service, ts);
CREATE INDEX access_log_status_hash ON access_log USING HASH (status);
CREATE INDEX access_log_trace_id    ON access_log (trace_id);
```

---

## 3. Ingest

### HTTP — JSON-first (recommended)

Don't build `INSERT` statements in your log pipeline. Send many rows in one JSON request:

```bash
curl -X POST http://localhost:5000/collections/access_log/bulk/rows \
  -H 'Content-Type: application/json' \
  -d '{
    "items": [
      {"fields": {"ts": 1714000000000000000, "bucket": 1713999900000000000, "service": "api", "severity": 2, "status": 200, "method": "GET", "path": "/health", "latency_ms": 3}},
      {"fields": {"ts": 1714000000100000000, "bucket": 1713999900000000000, "service": "api", "severity": 3, "status": 500, "method": "POST", "path": "/checkout", "latency_ms": 842}}
    ]
  }'
```

If one item is wrong, the whole request is refused and nothing is stored. See
[Ingest over HTTP](../api/ingest.md) for documents, files and the answers.

### HTTP — SQL (when you need expressions)

```bash
curl -X POST http://localhost:5000/query \
  -H 'Content-Type: application/json' \
  -d '{"query":"INSERT INTO access_log (ts, bucket, service, severity, status, method, \"path\", latency_ms) VALUES (1714000000000000000, 1713999900000000000, '\''api'\'', 2, 200, '\''GET'\'', '\''/health'\'', 3)"}'
```

### gRPC / drivers

Python:

```python
from reddb import Client

db = Client("localhost:55055")
db.insert_many("access_log", [
    {"ts": 1_714_000_000_000_000_000, "bucket": 1_713_999_900_000_000_000, "service": "api", "severity": 2,
     "status": 200, "method": "GET", "path": "/health",
     "latency_ms": 3},
    ...  # hundreds per batch for best throughput
])
```

Node / Bun:

```js
import { Client } from "reddb";
const db = new Client("localhost:55055");
await db.insertMany("access_log", batch);
```

Rust (in-process, highest throughput):

```rust
use reddb::storage::timeseries::{LogLine, LogPipeline, LogSeverity};

let pipe = LogPipeline::new("access_log", "ts", "1d").unwrap();

let lines: Vec<LogLine> = events.into_iter().map(|e| {
    LogLine::now(LogSeverity::Info, &e.service, &e.message)
        .with_field("latency_ms", e.latency_ms)
        .with_field("status", e.status as f64)
        .with_label("path", &e.path)
        .with_label("region", &e.region)
        .with_trace(&e.trace_id, &e.span_id)
}).collect();

pipe.ingest_batch(&lines);
```

### Performance tips

* **Always batch**. Hundreds of rows per INSERT. Single-row inserts
  hit ~30k/s; batched inserts hit ~800k/s on a laptop.
* **Keep `ts` monotonic per writer** — it lets Delta codec win
  maximum ratio on timestamps.
* Pre-group by `service`: your writer thread should emit contiguous
  runs of the same service so the `Dict` codec compresses best.
* Use the `application` Rust port (`LogPipeline::ingest_batch`) when
  you're in-process — it bypasses the wire layer entirely.

---

## 4. Querying

### Point lookups

```sql
-- A single trace's spans, chronologically
SELECT ts, service, span_id, latency_ms, message
FROM access_log
WHERE trace_id = 'c4fc28e8-9a1e-4a7e-9a5f-e4c3b8f2a1d9'
ORDER BY ts;
```

When you know the incident window, add `AND ts >= $1 AND ts < $2`
to the filter so the engine can skip chunks outside that window.

### Time-series dashboards

For a five-minute chart, store the interval start on every incoming
request as `bucket = ts - (ts % 300000000000)` using integer nanoseconds.
Group on that field and `service`. The refresh interval controls how
often the server runs the query independently of the bucket width.

```sql
CREATE MATERIALIZED VIEW access_5m AS
SELECT bucket, service, COUNT(*) AS hits,
       SUM(CASE WHEN status >= 500 THEN 1 ELSE 0 END) AS errors,
       AVG(latency_ms) AS avg_lat,
       APPROX_PERCENTILE(latency_ms, 0.99) AS p99
FROM access_log
GROUP BY bucket, service
REFRESH EVERY 5 m;

REFRESH MATERIALIZED VIEW access_5m;
SELECT bucket, service, hits, errors, avg_lat, p99
FROM access_5m ORDER BY bucket DESC;
```

For a single incremental measure, see
[continuous aggregates](../data-models/continuous-aggregates.md).

### Rank endpoints by server errors

Bind the start of the incident window to `$1` in Unix nanoseconds.

```sql
SELECT path, COUNT(*) AS errors
FROM access_log
WHERE ts >= $1 AND status >= 500
GROUP BY path
ORDER BY errors DESC
LIMIT 10;
```

### Tail (`tail -f`-style)

```sql
-- Bind the last timestamp read, in Unix nanoseconds.
SELECT * FROM access_log
WHERE ts > $1
ORDER BY ts
LIMIT 500;
```

In-process Rust callers can also use the bounded ring buffer:

```rust
let new_lines = pipe.tail_since(last_watermark_ns);
```

It's back-pressured by `recent_capacity` (default 4096) so a slow
consumer can't grow unbounded.

### Semantic search

To retrieve logs by meaning, index the message embeddings and keep the
trace ID alongside each vector. Follow the [vector search guide](./vector-search.md)
to load vectors and query the nearest matches. Use the trace ID to fetch
the original requests.

---

## 5. Retention

To delete each row 90 days after its insertion, add `RETENTION 90 d` when you create the
hypertable. A `TTL` on the hypertable doesn't delete rows.

In a hypertable that already exists, delete old rows yourself, for example once a day. This
removes the rows before a time in Unix nanoseconds:

```sql
ALTER TABLE access_log SET APPEND_ONLY = false;
DELETE FROM access_log WHERE ts < 1714000000000000000;
ALTER TABLE access_log SET APPEND_ONLY = true;
```

[Expiry and Retention](../data-models/partition-ttl.md) has the details.

A refresh of `access_5m` recomputes the result from the remaining rows.
For longer history, write each completed interval to a separate summary
table before you delete the raw rows. Use the bucket and service as the key
so a retry can replace the same summary.

---

## 6. Correlate errors with later requests

Find slow checkout failures first. Bind the lower timestamp bound in
nanoseconds to `$1`.

```sql
SELECT trace_id, user_id, ts
FROM access_log
WHERE path = '/checkout' AND latency_ms > 2000 AND status >= 500
  AND ts >= $1
ORDER BY ts DESC
LIMIT 20;
```

For a selected failure, bind its user ID and timestamp to find the next
request from that user. A shared user ID gives a timeline. Use the trace
ID instead when you need to follow one request across services.

```sql
SELECT path, ts, latency_ms
FROM access_log
WHERE user_id = $1 AND ts > $2
ORDER BY ts
LIMIT 1;
```

---

## 7. Dashboards: example Grafana panel

Point Grafana at the SQL endpoint:

```yaml
datasources:
  - name: RedDB
    type: postgres           # PG-wire compat
    url: localhost:5433
    database: prod
```

The bucket holds Unix nanoseconds. In Grafana, convert it to seconds
and use the Unix epoch macros for the selected range.

```text
SELECT bucket / 1000000000 AS time, service, hits
FROM access_5m
WHERE bucket >= $__unixEpochFrom() * 1000000000
  AND bucket < $__unixEpochTo() * 1000000000
ORDER BY bucket;
```

Grafana expands the macros before sending the query.

---

## 8. Observability: watching RedDB itself

Inspect the refresh status after a scheduled run. Check `last_error`
if the dashboard has stopped updating.

```sql
SELECT * FROM red.materialized_views WHERE name = 'access_5m';
```

---

## 9. Comparison

### vs Loki

| Dim                    | Loki | RedDB |
|------------------------|------|-------|
| Write throughput       | ⭐⭐⭐⭐ | ⭐⭐⭐ |
| Compression ratio      | ⭐⭐⭐ | ⭐⭐⭐⭐ (per-column codecs) |
| SQL analytics          | ❌ (LogQL only) | ✅ |
| Full-text search       | ⭐⭐ (greps) | ⭐⭐ (BM25) + ⭐⭐⭐⭐ semantic |
| Traces / graph         | ❌ | ✅ |
| Multi-model (logs + metrics + docs + vectors) | ❌ | ✅ |

### vs ClickHouse

| Dim                    | ClickHouse | RedDB |
|------------------------|-----------|-------|
| OLAP on billions of rows | ⭐⭐⭐⭐⭐ | ⭐⭐⭐⭐ (gap documented) |
| Compression codecs     | ⭐⭐⭐⭐⭐ (same surface)| ⭐⭐⭐⭐ (same codec family) |
| Time bucket / MVs      | ⭐⭐⭐⭐ (MVs, some effort) | ⭐⭐⭐⭐⭐ (continuous aggregates native) |
| Vector / graph / ML    | ❌ (via UDFs) | ✅ native |
| Operational complexity | ⭐⭐ (cluster setup hard) | ⭐⭐⭐⭐ (single binary) |

### vs Elasticsearch

| Dim                    | Elasticsearch | RedDB |
|------------------------|--------------|-------|
| Full-text search       | ⭐⭐⭐⭐⭐ | ⭐⭐ BM25 + ⭐⭐⭐⭐ semantic |
| Typed SQL analytics    | ⭐⭐ (SQL-ish) | ⭐⭐⭐⭐⭐ |
| Storage footprint      | ⭐⭐ (heavy) | ⭐⭐⭐⭐ (codec-dense) |
| JVM dependency         | yes | no — single Rust binary |
| ML classifier inline   | plugin | ✅ native |

### Short version

Use RedDB when:

* you want to keep logs, metrics, traces, and semantic search in
  one engine,
* you want SQL-first analytics,
* you can budget roughly the same ingest rate Loki delivers but
  want richer queries and ML on top.

**Don't** use RedDB when:

* you need multi-TB/day distributed ingest right now (wait for the
  distributed roadmap — see [`distributed-roadmap.md`](https://github.com/reddb-io/reddb/blob/a125f50845650ce0dd3e9c05cf9833da17a5a037/docs/legacy/architecture/distributed-roadmap.md)),
* your primary workload is fuzzy text search on enormous corpora
  (Elasticsearch is still the sharper tool there today).

---

## 10. Troubleshooting

**Q: Ingest rate is low.**
Check `wal.group_commit = true` in `red.config` (it is by default). Batch
your writes — 100+ rows per INSERT is the target. Run the ingest on
the same process as the store when possible (`LogPipeline`).

**Q: `time_bucket` queries scan every chunk.**
Check that the `WHERE` filter uses the partition key column
directly (`WHERE ts >= ... AND ts < ...`). Function-wrapped
predicates (`WHERE date_trunc('hour', ts) = ...`) don't prune.

**Q: The dashboard is stale.**
Check `last_error` in `red.materialized_views` and run
`REFRESH MATERIALIZED VIEW access_5m` to see any refresh error directly.

**Q: Disk usage keeps climbing.**
Without `RETENTION`, a hypertable keeps all rows until you
[delete them](../data-models/partition-ttl.md#delete-old-rows-from-a-hypertable), also with
a `TTL`.

**Q: I need `DELETE FROM log WHERE user_id = ...` for GDPR.**
An append-only table refuses `DELETE`. There are two ways to take the rows out
of query results:

- Keep a separate "redactions" table keyed by `user_id`, and leave those users
  out with an anti-join in every query. The rows stay stored.
- Turn append-only off with `ALTER TABLE … SET APPEND_ONLY = false`, use `DELETE`, and
  turn it on again.

**Neither way is proof that the values are gone.** We haven't confirmed that they
leave the database files, the write-ahead log or backups, so treat those as still
containing them. We can't promise that either way meets the GDPR.

---

## 11. Reference

Core primitives this guide uses:

* [Hypertables](../data-models/hypertables.md) — chunking by time.
* [Continuous aggregates](../data-models/continuous-aggregates.md) — incremental MVs.
* [Append-only tables](../data-models/append-only-tables.md) — declarative immutability.
* [Columnar execution + codecs](../engine/columnar-execution.md) — compression.
* [Competitive positioning](https://github.com/reddb-io/reddb/blob/a125f50845650ce0dd3e9c05cf9833da17a5a037/docs/legacy/architecture/competitive-positioning.md) — full TS/CH comparison.
* `reddb::storage::timeseries::LogPipeline` — the Rust helper shown in §3.

Questions / gaps / benchmarks to add? Open an issue tagged `logs`.
