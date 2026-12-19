# ADR 0087 — Canonical Collection Taxonomy & Contract v2

Status: accepted
Date: 2026-12-18

## Context

`CollectionModel` grew to 14 flat variants (`Table`, `Document`, `Graph`, `Vector`,
`Hll`, `Sketch`, `Filter`, `Kv`, `Config`, `Vault`, `Mixed`, `TimeSeries`, `Queue`,
`Metrics`), while the physical storage core (`EntityKind`) has only 6 native shapes
(`TableRow`, `GraphNode`, `GraphEdge`, `Vector`, `TimeSeriesPoint`, `QueueMessage`).

That flat enum conflated four distinct architectural concepts:

1. **Core data models** with distinct data topology and query algebra (`Table`,
   `Document`, `KV`, `Graph`, `Vector`, `TimeSeries`, `Queue`, `Stream`).
2. **Domain/policy profiles** built on top of a core model (`Config`, `Vault`,
   `Metrics`, plus `KIND blockchain` and `KIND vector.turbo` stored in hidden
   `red.config` sidecar markers outside `CollectionContract`).
3. **Singleton probabilistic structures** (`Hll`, `Sketch`, `Filter`) that are not
   collections of records at all, yet polluted `red.collections` and multiplied
   engine/VCS/UI switches.
4. **A legacy escape hatch** (`Mixed`) that punched holes in model enforcement
   (`declared_model == requested_model || declared_model == CollectionModel::Mixed`)
   and forced special-case planner/storage branches across ~40 call sites.

At the same time, RedDB needs a sustainable 10-year architecture that can support
every workload applications persist — including durable streams, universal TTL,
real-time statistical analytics (TimescaleDB/ClickHouse/Druid-grade rollups),
AI policies, verifiable ledgers, and ultra-fast caching — without an O(N) explosion
in `CollectionModel`.

## Decision

Organize RedDB around **four orthogonal layers**, with `CollectionContract` as the
single authoritative source of truth (retiring hidden `red.config` kind markers).

### Layer 1: 8 Core Collection Models (+ 1 reserved future slot)

`CollectionModel` becomes a **nested Rust ADT** pairing each Core Model with its
typed `Profile` enum (preserving exhaustive compile-time safety — especially for
security boundaries such as `Vault` and `Ledger` — while collapsing the flat
14-variant list):

```rust
pub enum CollectionModel {
    Table(TableProfile),           // Standard | Ledger
    Document,
    Kv(KvProfile),                 // Standard | Config | Vault
    Graph(GraphProfile),           // Standard | Tree
    Vector,                        // index strategy (Exact | Hnsw | Ivf | Turbo) on contract
    TimeSeries(TimeSeriesProfile), // Standard | Metrics
    Queue,
    Stream,
    // Reserved future additive slot: Blob (durable chunked binary objects)
}
```

Rules:
- **`CollectionModel::Mixed` is deleted from the live engine.** Multimodel
  workloads compose typed collections (logical references, `WITH EMBED`, `FROM ANY`,
  hybrid search) rather than mixing untyped entity kinds in one collection.
- **Hidden `red.config` kind markers are retired.** `blockchain` moves into
  `CollectionModel::Table(TableProfile::Ledger)` (+ `signed_by` on `CollectionContract`);
  `vector.turbo` moves into `VectorIndexStrategy::Turbo` on `CollectionContract`.
  Existing databases with legacy `red.config` markers migrate cleanly on writable boot.
- **Ergonomic DDL sugar remains valid.** `CREATE VAULT`, `CREATE CONFIG`,
  `CREATE METRICS`, `CREATE HYPERTABLE`, `CREATE COLLECTION ... KIND blockchain`,
  and `CREATE COLLECTION ... KIND vector.turbo` remain supported DDL presets that
  construct the canonical `(Model, Profile, Traits)` contract.
- **Catalog representation (`red.collections` and HTTP/gRPC/MCP/UI):**
  Every collection descriptor exposes:
  - `model`: one of the 8 core model strings (`table`, `document`, `kv`, `graph`,
    `vector`, `timeseries`, `queue`, `stream`)
  - `profile`: model-scoped profile string (`standard`, `ledger`, `config`, `vault`,
    `tree`, `metrics`)
  - `traits`: active orthogonal traits (`append_only`, `hypertable`, `columnar`,
    `ttl`, `signed`, `events`, `ai`, `vcs`, `ec`)

### Layer 2: Universal Composable Traits on `CollectionContract`

Cross-cutting capabilities attach orthogonally to `CollectionContract` rather than
creating new models:

- **Universal TTL / Retention (`default_ttl_ms`, per-entity `WITH TTL` / `WITH EXPIRES AT`,
  `retention_duration_ms`):** Supported across all applicable Core Models with two
  physical execution strategies under one user-facing concept:
  1. **Point-expiring models (`Table`, `Document`, `KV`, `Graph`, `Vector`, `Queue`):**
     ADR 0082 ordered expiry projection + bounded deadline sweeper (zero overhead for
     non-expiring items).
     - `Graph`: expiring a `GraphNode` cascades deletion to incident `GraphEdge`s so
       dangling edges never accumulate.
     - `Table(Ledger)`: **per-row TTL is forbidden at DDL/DML time** because deleting
       a middle block breaks the hash chain.
  2. **Time/offset-ordered models (`TimeSeries`, `Hypertable`, `Stream`):**
     Executed via O(1) sealed-chunk drop or stream head-offset advance rather than
     per-row WAL deletes.
- **Immutability & Integrity:** `append_only`, `signed_by` (Ed25519 allowlist).
- **Analytical Storage:** `analytical_storage` (time-chunked Hypertable + RDCC columnar
  sealing).
- **Events & AI:** `subscriptions` (`WITH EVENTS`), `ai_policy` (ADR 0057: sync
  `MODERATE` gate + async CDC `EMBED` / `VISION`).
- **Versioning, Consistency & Security:** `vcs` history, `ec` field reducers, RLS,
  and tenant scoping.

### Layer 3: Rich & Mergeable Data Types (Sketches + CRDTs)

Probabilistic and eventual-consistency primitives live as **value/column data types
with associative merge semantics** rather than collection models:

- **Statistical sketches:** `HLL`, `CMS` (Count-Min Sketch), `Cuckoo`, `TDigest`
  (reusing `storage/primitives/`).
  - Exposed in SQL via direct approximate aggregates (`APPROX_COUNT_DISTINCT`,
    `APPROX_PERCENTILE`, `APPROX_TOP_K`) and two-step mergeable rollup functions
    (`hll_state` / `hll_merge` / `hll_count`, `tdigest_state` / `tdigest_merge` /
    `tdigest_quantile`) for Continuous Aggregates (TimescaleDB/ClickHouse pattern).
- **CRDT / Eventual Consistency types:** `Counter` (Sum/G-Counter), `Max`/`Min`,
  `LWW`, future `ORSet` (unifying `src/ec/` reducers with algebraic merge semantics
  for VCS and edge/multi-region sync).
- **Spatial & Domain types:** `GeoPoint`, `Latitude`, `Longitude`, future `GeoPolygon`,
  `NodeRef`, `BlobRef`.

### Layer 4: Auxiliary Engine Structures & Services

Objects that accelerate, cache, summarize, or project data — not user-record
collections:

- **Sketches registry (`red.sketches`):** Replaces `CollectionModel::{Hll, Sketch, Filter}`
  for standalone live synopses (`CREATE HLL / SKETCH / FILTER` remain supported SQL
  verbs). Stored in a **single range-sharded, RF=3 replicated system collection**
  keyed by sketch name with monotonic `prob_version` and zero local probabilistic WAL
  writes in cluster mode (preserving the B-22 / PR #3489 cluster durability fix
  without allocating one Raft range per sketch).
- **Cache Engine (`BlobCache`, ADR 0006):** Remains a dedicated node-local L1/L2
  exact-key byte cache service — NOT a `CollectionModel` — serving both internal SQL
  query caching (`runtime.result_cache` with table-dependency invalidation) and
  application/REST caching (`/cache/ns/*`, SDK `db.cache`). Durable, replicated
  key-value state stays in `CollectionModel::Kv` (accelerated by a parser-bypass
  RedWire binary fast-path).
- **Indexes:** `B-Tree`, `Hash`, `Bitmap`, `H3`, `FullText/BM25`, `Context`,
  `HNSW`/`IVF`/`TurboQuant`, `Adjacency`, `ZoneMap`/`Bloom`.
- **Views & Notifications:** Views, Materialized Views, Continuous Aggregates,
  Graph Analytics virtual views, and Ephemeral Notifications (ADR 0028).

## Cluster & Performance Invariants

1. **Single replicated `red.sketches` collection:** All standalone HLL/CMS/Cuckoo
   state replicates via the range-sharded `red.sketches` system collection with
   monotonic `prob_version`; `red.config` stays strictly for configuration.
2. **Range-Owner-only TTL sweeps:** In cluster mode, only the current range owner
   executes ADR 0082 deadline sweeps, `TimeSeries` chunk drops, or `Stream`
   head-offset advances and replicates the resulting deletes/truncations to hot
   mirrors. Mirrors never sweep independently (preventing clock-skew `mirror_digest`
   divergence and snapshot storms).
3. **Deterministic compile-time routing:** Removing `Mixed` and hidden `red.config`
   kind markers guarantees every Core Model has one compile-time `shard_column` and
   `mirror_digest` contract, keeping Raft DDL propagation atomic across restarts.
4. **KV vs Cache speed boundary:** `BlobCache` serves lock-free-first L1 hits with
   zero MVCC/Raft overhead; `KV` pairs RF=3 durability with a parser-bypass RedWire
   binary fast-path.

## Phased Delivery Plan

Each phase ships as an independently tested, reviewable PR:

1. **Phase 1 — ADR 0087 & Glossary Alignment:** Lock this ADR and update
   `.red/context/data-model.md`.
2. **Phase 2 — Delete `CollectionModel::Mixed`:** Stop creating mixed collections,
   remove all `Mixed` branches across crates, and update catalog/VCS/enforcement tests.
3. **Phase 3 — Nested `Model(Profile)` ADT, `Stream`, & Contract Consolidation:**
   Refactor `CollectionModel` to the nested `Model(Profile)` ADT, add `Stream`, move
   `blockchain` and `vector.turbo` into `CollectionContract` (with boot migration),
   and emit `model` + `profile` + `traits` from `red.collections` and catalog JSON.
4. **Phase 4 — Replicated `red.sketches`:** Move `Hll`, `Sketch`, `Filter` out of
   `CollectionModel` into the single range-sharded replicated `red.sketches` system
   collection and expose the `red.sketches` virtual catalog view.
5. **Phase 5 — Universal TTL & Cluster Range-Owner-Only Sweeps:** Enforce `Ledger`
   per-row TTL rejection, `Graph` edge-cascade expiry, O(1) `TimeSeries`/`Stream`
   truncation, and strict Range-Owner-only sweeps in cluster mode.
6. **Phase 6 — Tier B SQL Statistical Analytics:** Wire `APPROX_COUNT_DISTINCT` (HLL),
   `APPROX_PERCENTILE` (TDigest), `APPROX_TOP_K` (CMS), and mergeable `HLL`/`TDIGEST`
   rollup column types + functions for Continuous Aggregates.
7. **Phase 7 — Docs, `llms.txt`, `red-ui`, & Cluster Benchmark Re-Verification:**
   Align public docs, generated `llms.txt`, and `red-ui` to `(model, profile, traits)`,
   and re-run RF=3 chaos & Cassandra/ScyllaDB/TimescaleDB benchmarks.

## Consequences

- `CollectionModel` shrinks from 14 ad-hoc variants to 8 orthogonal Core Models with
  exhaustive profile enums (`Table`, `Document`, `KV`, `Graph`, `Vector`, `TimeSeries`,
  `Queue`, `Stream`), leaving a clean future slot for `Blob`.
- Cross-cutting features (VCS, RLS, TTL, transactions, Raft sharding, UI renderers)
  compound across profiles instead of multiplying by 14+ flat models.
- Existing SQL DDL sugar stays ergonomic while `CollectionContract` becomes the
  single, inspectable source of truth across all transports and cluster nodes.
