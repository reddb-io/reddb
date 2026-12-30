# Probabilistic Commands

SQL commands for standalone HyperLogLog, Count-Min Sketch, and Cuckoo Filter synopses (ADR 0087 Layer 4). These are durable auxiliary engine objects persisted in the single range-sharded, RF=3 replicated `red.sketches.state` system collection and inspected via `SELECT * FROM red.sketches` — they are **not** `CollectionModel`s and do not appear in user `red.collections` or `SHOW COLLECTIONS`.

> **Feeding:** standalone sketches in `red.sketches` are fed with their own `ADD` verbs
> (`HLL ADD`, `SKETCH ADD`, `FILTER ADD`), **not** `INSERT INTO` — table DML
> against a sketch name fails with `INVALID_OPERATION`. See
> [Feeding standalone sketches](/data-models/probabilistic.md#feeding-standalone-sketches).
>
> **Inline SQL analytics:** to compute approximate distinct counts, tail percentiles,
> top-K heavy hitters, or mergeable rollups directly over any `Table`, `TimeSeries`,
> or `Stream` collection without creating standalone sketches, use Tier B SQL
> aggregates (`APPROX_COUNT_DISTINCT`, `APPROX_PERCENTILE`, `APPROX_TOP_K`,
> `HLL_STATE`/`HLL_MERGE`/`HLL_COUNT`, `TDIGEST_STATE`/`TDIGEST_MERGE`/`TDIGEST_QUANTILE`).
> See [SELECT › Approximate Aggregates & Mergeable Rollups](select.md#approximate-aggregates--mergeable-rollups-tier-b-sql-analytics).

## HyperLogLog (HLL)

Approximate distinct counting with ~0.81% standard error and ~16 KB memory.

```sql
CREATE HLL <name> [IF NOT EXISTS]
HLL ADD <name> '<element1>' '<element2>' ...
HLL COUNT <name> [<name2> ...]
HLL MERGE <dest> <source1> <source2> ...
HLL INFO <name>
DROP HLL <name> [IF EXISTS]
```

### Example: Unique Visitors

```sql
CREATE HLL daily_visitors

-- Track page views (duplicates handled automatically)
HLL ADD daily_visitors 'user_123' 'user_456' 'user_123'

-- Approximate count of distinct visitors
HLL COUNT daily_visitors
-- {"count": 2}

-- Merge regional counters
HLL MERGE all_visitors us_visitors eu_visitors

-- Check memory usage
HLL INFO daily_visitors
-- {"name": "daily_visitors", "count": 2, "memory_bytes": 16408}
```

## Count-Min Sketch (SKETCH)

Frequency estimation. Always overestimates, never underestimates.

```sql
CREATE SKETCH <name> [WIDTH <w>] [DEPTH <d>] [IF NOT EXISTS]
SKETCH ADD <name> '<element>' [<count>]
SKETCH COUNT <name> '<element>'
SKETCH MERGE <dest> <source1> <source2> ...
SKETCH INFO <name>
DROP SKETCH <name> [IF EXISTS]
```

### Example: Click Tracking

```sql
CREATE SKETCH clicks WIDTH 2000 DEPTH 7

SKETCH ADD clicks 'btn_signup'
SKETCH ADD clicks 'btn_signup' 5
SKETCH ADD clicks 'btn_login' 3

SKETCH COUNT clicks 'btn_signup'
-- {"estimate": 6}

SKETCH INFO clicks
-- {"name": "clicks", "width": 2000, "depth": 7, "total": 9, "memory_bytes": 112120}
```

## Cuckoo Filter (FILTER)

Membership testing with deletion support.

```sql
CREATE FILTER <name> [CAPACITY <n>] [IF NOT EXISTS]
FILTER ADD <name> '<element>'
FILTER CHECK <name> '<element>'
FILTER DELETE <name> '<element>'
FILTER COUNT <name>
FILTER INFO <name>
DROP FILTER <name> [IF EXISTS]
```

### Example: Session Tracking

```sql
CREATE FILTER sessions CAPACITY 500000

FILTER ADD sessions 'sess_abc123'
FILTER CHECK sessions 'sess_abc123'
-- {"exists": true}

FILTER DELETE sessions 'sess_abc123'
FILTER CHECK sessions 'sess_abc123'
-- {"exists": false}
```

## Inspecting Standalone Sketches

Query the read-only [`red.sketches`](/reference/red-schema.md#redsketches) virtual view to list all live standalone synopses:

```sql
SELECT name, kind, estimate, memory_bytes, parameters
FROM red.sketches
ORDER BY name;
```

## See Also

- [Probabilistic Structures](/data-models/probabilistic.md) -- Detailed guide with accuracy tables
- [Search Commands](/query/search-commands.md) -- Vector and text search

<!-- contract-matrix:begin -->
## Public-surface support

> Generated from [`docs/legacy/conformance/public-surface-contract-matrix.json`](/docs/legacy/conformance/public-surface-contract-matrix.json) by `scripts/docs/gen-docs-from-matrix.mjs`. Do not edit between the markers by hand — run `node scripts/docs/gen-docs-from-matrix.mjs --write`. The matrix is the source of truth; this block can never claim more than it, and CI (`docs-matrix`) fails on drift.
>
> The public promises this document makes, and the status of each surface.

| Promise | sql | http | redwire | grpc | driver_helpers |
| --- | --- | --- | --- | --- | --- |
| **PSC-005** — HLL/SKETCH/FILTER expose write and read commands for cardinality, frequency, and membership. | ⚠️ partial | ❌ unsupported | ❌ unsupported | ❌ unsupported | ⚠️ partial |

_Status legend: ✅ supported · ⚠️ partial (known gaps) · ❌ unsupported._
<!-- contract-matrix:end -->
