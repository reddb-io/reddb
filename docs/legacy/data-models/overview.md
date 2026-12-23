# Data Model Overview

RedDB exposes multiple kinds of "structure", and they are not all the same thing.

## Which model fits my use case?

```text
  Is the data a sequence of timestamped measurements?
  ├─ yes ─── Needs Prometheus/Grafana compatibility?
  │          ├─ yes ─── [Metrics] (planned) + [Time-Series] internals
  │          └─ no ──── Query by time window + aggregate?
  │                     ├─ yes ─── [Time-Series] + [Hypertables] + [Continuous Aggregates]
  │                     └─ no ──── [Time-Series] (raw append + downsample)
  │
  Is the data a point-in-time record with a stable schema?
  ├─ yes ─── Need typed columns + joins?
  │          ├─ yes ─── [Tables]
  │          └─ no, schema-free payload ─── [Documents]
  │
  Is the access pattern key → value?
  ├─ yes ─── [Key-Value]
  │          Need arbitrary bytes + TTL + invalidation?
  │          └─ yes ─── [Cache]
  │
  Is it a queue of jobs / events for workers?
  ├─ yes ─── Need per-message ACK / retries / DLQ?
  │          ├─ yes ─── [Queues]
  │          └─ no, append-only ordered event log ─── [Streams] (`CREATE COLLECTION ... KIND stream`)
  │
  Do you need similarity search over embeddings?
  ├─ yes ─── [Vectors]  (optionally combined with [Graphs] for RAG)
  │
  Are relationships between entities first-class?
  ├─ yes ─── [Graphs]
  │
  Do you need named measures, KPIs, SLIs, or SLOs over existing data?
  ├─ yes ─── [Analytics v0 Ontology] + metric descriptors
```

Most non-trivial workloads combine two or three of these on the same
data; see [Competitive Positioning](/architecture/competitive-positioning.md)
for why that's the RedDB advantage.

The most important naming rule is this: a `collection` is the named logical container, while the 8 core collection models (`table`, `document`, `kv`, `graph`, `vector`, `time_series`, `queue`, and `stream`) and their model-scoped profiles (`ledger`, `config`, `vault`, `tree`, `metrics`) define the contract layered on top. `BlobCache` and `red.sketches` are Layer 4 auxiliary engine services, not `CollectionModel`s. RedDB does not use a hierarchy where a collection contains multiple tables and documents as separate child objects, and `CollectionModel::Mixed` is retired.

For application design, think in **user-facing data models** such as tables, documents, queues, and time-series.
Analytics v0 sits above those models as a metric-centric catalog: raw data stays in ordinary collections,
metric descriptors are named measures over that data, KPI and SLI are roles on metrics, and SLO is a
separate objective over an SLI metric.
For engine work, compatibility checks, and storage refactors, it also matters to distinguish those models from
the **native persisted entity kinds** in the unified storage core and from **supporting engine structures** such as
indexes and probabilistic sketches.

Public query and API results describe every stored value as an **item**. Each
item has a RedDB ID, exposed as `rid`, plus the standard envelope fields
`collection`, `kind`, `tenant`, `created_at`, and `updated_at`. The public item
`kind` values are `row`, `document`, `kv`, `node`, `edge`, and `vector`.

## The Four-Layer Architecture (ADR 0087)

RedDB organizes everything it persists into four explicit layers so models stay
orthogonal and every `CollectionContract` has one unambiguous storage, routing,
and TTL semantics:

| Layer | What it means | Examples |
|:------|:--------------|:---------|
| **Layer 1: 8 Core Collection Models (+ Profiles)** | The canonical `CollectionModel` ADT stored in `red.collections` (`model` + `profile`) | `Table(Standard \| Ledger)`, `Document`, `KV(Standard \| Config \| Vault)`, `Graph(Standard \| Tree)`, `Vector`, `TimeSeries(Standard \| Metrics)`, `Queue`, `Stream` |
| **Layer 2: Universal Composable Traits** | Orthogonal capabilities attached to `CollectionContract` (`red.collections.traits`) | Universal `TTL` / `retention`, `append_only`, `signed_by`, `hypertable` / `columnar`, `WITH EVENTS`, `ai_policy`, `vcs`, `ec`, RLS / tenancy |
| **Layer 3: Rich & Mergeable Data Types** | Value/column types and SQL aggregates with associative merge semantics | Spatial (`GeoPoint`, H3), Tier B SQL statistical sketches (`APPROX_COUNT_DISTINCT`, `APPROX_PERCENTILE`, `APPROX_TOP_K`, `HLL_STATE`/`HLL_MERGE`/`HLL_COUNT`, `TDIGEST_STATE`/`TDIGEST_MERGE`/`TDIGEST_QUANTILE`), CRDT / EC reducers |
| **Layer 4: Auxiliary Engine Services** | Structures that accelerate, cache, summarize, or project data — not `CollectionModel`s | `red.sketches` (standalone HLL/CMS/Cuckoo), `BlobCache` (L1 RAM + L2 `red.cache.blob_l2`), Indexes, Views / Continuous Aggregates, Ephemeral Notifications |

`CollectionModel::Mixed` is retired; every collection declares a single core model and profile.

## Collection First Mental Model

Use this mental model throughout the docs:

- `users` is a collection with `model = 'table', profile = 'standard'` (or `profile = 'ledger'` for hash-chained audit logs).
- `events` is a collection with `model = 'stream'` (append-only, timestamped, ordered retention) or `model = 'document'`.
- `config` and `secrets` are `model = 'kv'` collections specialized with `profile = 'config'` and `profile = 'vault'`.
- `telemetry` and `app_metrics` are `model = 'time_series'` collections with `profile = 'standard'` and `profile = 'metrics'`.
- Standalone probabilistic sketches (`CREATE HLL / SKETCH / FILTER`) live in `red.sketches` rather than `red.collections`.

This is why many APIs are shaped like `/collections/{name}/rows`, `/collections/{name}/documents`, or
`/collections/{name}/vectors`: the collection name stays stable, while the endpoint expresses the model
semantics for the entities you are writing or reading.

## User-Facing Data Models

These are the main structures most users mean when they ask "what can I build in RedDB?"

| Model | Main write path | Main query path | Best for | Native backing |
|:------|:----------------|:----------------|:---------|:---------------|
| Tables & Rows | `CREATE TABLE`, `INSERT INTO users (...)` | `SELECT`, `UPDATE`, `DELETE` | Structured records with typed fields | Native `TableRow` |
| Documents | `INSERT INTO logs DOCUMENT VALUES ({...})` | `SELECT`, `FROM ANY`, field projections | Flexible JSON payloads | User-facing model over the unified collection path |
| Key-Value | `INSERT INTO config KV (key, value) VALUES (...)` or KV HTTP API | KV API, `SELECT key, value FROM config` | Config, sessions, flags, cache-like lookups | User-facing model over the unified collection path |
| Cache | HTTP `/cache/ns/*`, SDK `db.cache.*` over HTTP | Exact key lookup, existence check, invalidation APIs | Arbitrary cached blobs with TTL and explicit invalidation | Supporting engine structure; see [Remote Blob Cache](/api/cache.md) |
| Graphs | `INSERT INTO network NODE ...`, `INSERT INTO network EDGE (label, from_rid, to_rid) ...` | `MATCH`, `GRAPH ...`, `PATH ...` | Relationships, traversals, analytics | Native `GraphNode` and `GraphEdge` |
| Vectors | `INSERT INTO embeddings VECTOR (...)` | `VECTOR SEARCH`, `HYBRID ... VECTOR SEARCH` | Embeddings, semantic retrieval, RAG | Native `Vector` |
| Metrics | `CREATE METRICS`, Prometheus `remote_write` | Prometheus query API subset, native metrics plans, SQL follow-up | SRE dashboards, Prometheus/Grafana backend, retained rollups | Operational telemetry model over time-series internals |
| Time-Series | `CREATE TIMESERIES`, `INSERT INTO cpu_metrics (...)` | `SELECT`, `time_bucket(...)`, range filters | Metrics, telemetry, sensor data | Native `TimeSeriesPoint` |
| Queues & Deques | `CREATE QUEUE`, `QUEUE PUSH`, `QUEUE READ`, `QUEUE ACK` | Queue commands and consumer-group flow | Job queues, retries, DLQ, work distribution | Native `QueueMessage` |
| Streams | `CREATE COLLECTION ... KIND stream`, `INSERT INTO ...` | `SELECT`, ordered retention (`SET RETENTION`) | Append-only event logs with automatic timestamps | Append-only time-ordered `TableRow` |
| Events | `WITH EVENTS`, `ALTER TABLE ... ADD SUBSCRIPTION` | Queue reads over event payloads | CDC, audit, cache invalidation, downstream sync | Event envelope stored as queue messages |

## Native Persisted Entity Kinds

At the storage-core layer, RedDB currently persists these native entity kinds:

- `TableRow`
- `GraphNode`
- `GraphEdge`
- `Vector`
- `TimeSeriesPoint`
- `QueueMessage`

These are the shapes that matter most when you are reviewing:

- file-format compatibility
- checkpoint / reopen behavior
- collection recovery paths
- storage-engine refactors
- regressions caused by changes in unified persistence

## The Important Distinction for Documents and KV

Documents and KV are first-class **user-facing** models, but they do **not** currently introduce separate native
entity kinds in the storage core.

That distinction is important because it explains how regressions usually spread:

- Refactors in the generic row / unified collection plumbing can affect **tables, documents, and KV** together.
- Refactors in native queue persistence tend to affect **queues** directly.
- Refactors in native point storage tend to affect **time-series** directly.
- Graph and vector issues usually stay closer to their own native entity kinds.

If you are auditing backward compatibility after a storage refactor, this is one of the first distinctions to keep
in mind.

## Supporting Structures You Can Also Build

RedDB also lets you create important supporting structures that are not collection entities themselves.

### Indexes

Indexes accelerate reads and are attached to collections / columns rather than stored as user entities.

| Structure | Syntax | Best for |
|:----------|:-------|:---------|
| B-Tree | `CREATE INDEX idx_created ON events (created_at)` | General ordered lookups and ranges |
| Hash | `CREATE INDEX idx_email ON users (email) USING HASH` | Exact-match lookups |
| Bitmap | `CREATE INDEX idx_status ON orders (status) USING BITMAP` | Low-cardinality analytical filters |
| H3 | `CREATE INDEX idx_location ON sites (location) USING H3` | Spatial search |
| Context Index | `CREATE TABLE ... WITH CONTEXT INDEX ON (host, email)` | Cross-model context search and identity resolution |

### Probabilistic Structures (`red.sketches` & Tier B SQL Analytics)

Standalone synopses (`CREATE HLL / SKETCH / FILTER`) are durable auxiliary engine
objects persisted in the single range-sharded replicated `red.sketches.state`
collection and surfaced via `SELECT * FROM red.sketches` — they do not appear in
user `red.collections`. For analytics over regular tables and time-series
collections, use Tier B SQL approximate aggregates (`APPROX_COUNT_DISTINCT`,
`APPROX_PERCENTILE`, `APPROX_TOP_K`) and mergeable rollup functions
(`HLL_STATE`/`HLL_MERGE`/`HLL_COUNT`, `TDIGEST_STATE`/`TDIGEST_MERGE`/`TDIGEST_QUANTILE`).

| Structure | Syntax | Best for |
|:----------|:-------|:---------|
| HyperLogLog | `CREATE HLL visitors` / `APPROX_COUNT_DISTINCT(col)` / `HLL_STATE(col)` | Approximate distinct counts & mergeable rollups |
| T-Digest | `APPROX_PERCENTILE(col, 0.99)` / `TDIGEST_STATE(col)` | Bounded-memory tail quantiles & mergeable rollups |
| Count-Min Sketch / Top-K | `CREATE SKETCH clicks WIDTH 2000 DEPTH 7` / `APPROX_TOP_K(col, 10)` | Approximate frequency estimation & heavy hitters |
| Cuckoo Filter | `CREATE FILTER sessions CAPACITY 500000` | Approximate membership with deletion |

## Quick Selection Guide

Use this as the fast decision tree:

- Need typed columns, constraints, and conventional SQL: use **Tables & Rows** (`Table(Standard)`).
- Need tables where UPDATE/DELETE must be rejected (audit, events): use **Append-Only Tables** or **Hash-Chained Ledgers** (`Table(Ledger)` via `CREATE COLLECTION ... KIND ledger`).
- Need flexible JSON payloads: use **Documents**.
- Need direct lookup by key (with durable RF=3 replication, config history, or sealed secrets): use **Key-Value** (`KV(Standard | Config | Vault)`).
- Need arbitrary node-local cached bytes, rich TTL, and explicit invalidation without Raft/MVCC overhead: use **Blob Cache** (Layer 4 auxiliary engine service).
- Need relationships, traversals, trees, or graph analytics: use **Graphs** (`Graph(Standard | Tree)`).
- Need embedding similarity or semantic retrieval (standard HNSW/IVF or TurboQuant): use **Vectors**.
- Need Prometheus/Grafana-compatible operational telemetry: use **Metrics** (`TimeSeries(Metrics)`); this is separate from the Analytics v0 descriptor catalog.
- Need timestamp-first metrics with retention and downsampling: use **Time-Series** (`TimeSeries(Standard)`).
- Need automatic chunk partitioning by time: use **Hypertables**. [Old rows aren't deleted automatically](./partition-ttl.md).
- Need pre-aggregated dashboards with incremental refresh: use **Continuous Aggregates**.
- Need named measures, KPI/SLI roles, or SLO objectives over existing data: use **Analytics v0** metric descriptors.
- Need job processing, retries, DLQ, or consumer groups: use **Queues & Deques**.
- Need a durable, append-only ordered event log with automatic timestamps and retention sweeps: use **Streams** (`CREATE COLLECTION ... KIND stream`).
- Need approximate counting, quantiles, top-K, or membership at low memory cost: use **Probabilistic & Statistical Analytics** (inline Tier B SQL aggregates or standalone `red.sketches`).

## See Also

- [Tables & Rows](/data-models/tables.md)
- [Append-Only Tables](/data-models/append-only-tables.md)
- [Documents](/data-models/documents.md)
- [Key-Value](/data-models/key-value.md)
- [Cache](/data-models/cache.md)
- [Graphs](/data-models/graphs.md)
- [Vectors & Embeddings](/data-models/vectors.md)
- [Analytics v0 Ontology](/data-models/analytics.md)
- [Metrics](/data-models/metrics.md)
- [Time-Series](/data-models/timeseries.md)
- [Hypertables](/data-models/hypertables.md)
- [Continuous Aggregates](/data-models/continuous-aggregates.md)
- [Expiry and Retention](/data-models/partition-ttl.md)
- [Queues & Deques](/data-models/queues.md)
- [Probabilistic Structures](/data-models/probabilistic.md)
- [CREATE INDEX](/query/create-index.md)
- [Using RedDB for Logs](/guides/using-reddb-for-logs.md)
