# SELECT

The `SELECT` statement retrieves records from a collection with optional filtering, sorting,
grouping, and pagination.

Prefer positional parameters for runtime values:

```ts
const sql = "SELECT name, email FROM users WHERE age > $1 AND active = $2 ORDER BY name LIMIT $3";
const params = [21, true, 10];
const rows = await db.query(sql, params);
```

The parameterized-query design is tracked in
[ADR #352](https://github.com/reddb-io/reddb/issues/352).

## Syntax

```sql
SELECT [columns | *]
[FROM table_name [AS alias] | FROM ANY]
[WHERE condition]
[GROUP BY column [, ...]]
[HAVING condition]
[ORDER BY column [ASC|DESC] [, ...]]
[LIMIT n]
[OFFSET n]
[WITH EXPAND GRAPH [DEPTH n] | CROSS_REFS | ALL]
```

## Basic Examples

### Select All Columns

```sql
SELECT * FROM users
```

### Select Specific Columns

```sql
SELECT name, email, age FROM users
```

### With Scalar Functions

```sql
SELECT wallet_id,
       MONEY_ASSET(balance) AS asset,
       MONEY_MINOR(balance) AS minor_units
FROM wallets
```

### With Filters

```sql
SELECT * FROM users WHERE age > $1 AND active = $2
```

### Filtering on a calculated integer

Keep both operands as integers when comparing large identifiers. These
two values differ by one, but converting them to `FLOAT` can lose that
difference.

```sql
CREATE TABLE n (id INT, big BIGINT);
INSERT INTO n (id, big) VALUES (1, 9007199254740992), (2, 9007199254740993);
SELECT id AS v FROM n WHERE big + 1 = 9007199254740994;
```

Only row 2 matches. With integer operands, `+`, `-`, `*` and `%` keep the
calculation exact in the filter, including for `BIGINT` and `UNSIGNED`.
The same condition in `UPDATE` or `DELETE` selects the same row.

If you bind large values over HTTP, use the
[exact integer representation](../api/http.md#exact-numeric-body-representation)
so the client preserves the digits before the server evaluates the filter.

### Universal SELECT Without FROM

```sql
SELECT * WHERE passport = $1
SELECT * WHERE host = $1 AND severity = 'critical'
```

When `FROM` is omitted, the parser uses the universal source `any`. For plain
attribute filters, the executor first narrows candidate collections using
declared columns/contracts when available, keeps dynamic collections whose
shape is unknown, and then applies the real `WHERE` filter to the records. Use
this form when you intentionally want to search all eligible collections by
field. Use `FROM users` when the collection is known.

### Ordered Results

```sql
SELECT * FROM users ORDER BY created_at DESC LIMIT $1
```

### With Pagination

```sql
SELECT * FROM hosts ORDER BY ip ASC LIMIT $1 OFFSET $2
```

## Filter Operators

| Operator | Example | Description |
|:---------|:--------|:------------|
| `=` | `age = 30` | Equality |
| `!=` | `status != 'inactive'` | Inequality |
| `>` | `age > 21` | Greater than |
| `>=` | `score >= 90` | Greater than or equal |
| `<` | `price < 100` | Less than |
| `<=` | `count <= 5` | Less than or equal |
| `AND` | `a > 1 AND b < 10` | Logical AND |
| `OR` | `a = 1 OR b = 2` | Logical OR |
| `NOT` | `NOT active` | Logical NOT |
| `LIKE` | `name LIKE '%alice%'` | Pattern matching: `%` is any text, `_` one character. `\%` and `\_` are the characters themselves. For a backslash write `\\\\` in SQL text, or `\\` in a parameter |
| `ILIKE` | `name ILIKE '%alice%'` | The same, but ignores upper and lower case |
| `IN` | `status IN ('active', 'pending')` | Set membership |
| `IS NULL` | `email IS NULL` | Null check |
| `IS NOT NULL` | `email IS NOT NULL` | Non-null check |
| `BETWEEN` | `age BETWEEN 18 AND 65` | Range check |

## Column Aliases

```sql
SELECT name AS user_name, age AS user_age FROM users
```

You can alias scalar-function results the same way:

```sql
SELECT MONEY('BTC 0.125') AS starting_balance
FROM wallets
LIMIT 1
```

## Table Aliases

```sql
SELECT u.name, u.email FROM users AS u WHERE u.active = true
```

## Response Envelope

Every query returns a standard envelope:

```json
{
  "ok": true,
  "mode": "sql",
  "statement": "SELECT * FROM users WHERE age > 21",
  "engine": "table",
  "columns": ["rid", "collection", "kind", "tenant", "created_at", "updated_at", "name", "email", "age"],
  "record_count": 3,
  "records": [...]
}
```

| Field | Description |
|:------|:------------|
| `ok` | Whether the query succeeded |
| `mode` | Query mode (`sql`, `gremlin`, `sparql`, `natural`) |
| `statement` | The original query string |
| `engine` | Which engine executed (`table`, `graph`, `vector`, `hybrid`) |
| `columns` | Column names in the result set |
| `record_count` | Number of records returned |
| `records` | Array of result records |

## Executing via HTTP

```bash
curl -X POST http://127.0.0.1:5000/query \
  -H 'content-type: application/json' \
  -d '{"query": "SELECT name, email FROM users WHERE age > $1 ORDER BY name LIMIT $2", "params": [21, 10]}'
```

## Executing via gRPC

```bash
grpcurl -plaintext \
  -d '{"query": "SELECT * FROM users WHERE active = $1", "params": [{"boolValue": true}]}' \
  127.0.0.1:55055 reddb.v1.RedDb/Query
```

## GROUP BY / HAVING

Group results by one or more columns. You can combine `GROUP BY` with `HAVING` to filter groups and with `ORDER BY` to sort them.

### Group by a Single Column

```sql
SELECT status FROM users GROUP BY status
```

### Group by Multiple Columns

```sql
SELECT dept, role FROM employees GROUP BY dept, role
```

### Filter and Sort Groups

```sql
SELECT dept FROM employees GROUP BY dept HAVING dept > 5 ORDER BY dept
```

`HAVING` applies its condition **after** grouping, so it filters entire groups rather than individual rows.

### Time-Series Grouping with `time_bucket()`

For native time-series collections, you can group samples into fixed windows directly in SQL:

```sql
SELECT time_bucket(5m) AS bucket,
       avg(value) AS avg_value,
       count(*) AS samples
FROM cpu_metrics
WHERE metric = $1
GROUP BY time_bucket(5m)
ORDER BY bucket ASC
```

Time-series records expose `metric`, `value`, `timestamp_ns`, and the aliases `timestamp` / `time`,
plus `tags` as a JSON object. `time_bucket(5m)` uses the record timestamp automatically. If you need
an explicit column, use `time_bucket(5m, timestamp_ns)`.

### Approximate Aggregates & Mergeable Rollups (Tier B SQL Analytics)

Run bounded-memory statistical analytics over any `Table`, `TimeSeries`, or `Stream` collection without creating standalone sketch objects (ADR 0087 Layer 3):

| Function | Kind | Arguments | Returns | Notes |
|:---------|:-----|:----------|:--------|:------|
| `APPROX_COUNT_DISTINCT(col)` | Aggregate | Expression | `Integer` | HyperLogLog (precision 14, ~0.81% std error, ~16 KB state) |
| `APPROX_PERCENTILE(col, p)` | Aggregate | Numeric expr, quantile `p ∈ [0.0, 1.0]` (default `0.5`) | `Float` | Merging T-Digest approximate quantile |
| `APPROX_TOP_K(col, k)` | Aggregate | Expression, `k` (default `10`) | `Array<Text>` | Space-Saving heavy-hitter frequency sketch |
| `HLL_STATE(col)` | Aggregate | Expression | `Blob` | Binary HyperLogLog register state for storage in rollup tables |
| `HLL_MERGE(state)` | Aggregate | `Blob` state column | `Blob` | Associative merge of multiple HLL state blobs |
| `HLL_COUNT(state)` | Scalar | `Blob` state | `Integer` | Extract approximate distinct count from an HLL state blob |
| `TDIGEST_STATE(col)` | Aggregate | Numeric expr | `Blob` | Binary T-Digest state (`RTD1`) for storage in rollup tables |
| `TDIGEST_MERGE(state)` | Aggregate | `Blob` state column | `Blob` | Associative merge of multiple T-Digest state blobs |
| `TDIGEST_QUANTILE(state, p)` | Scalar | `Blob` state, quantile `p ∈ [0.0, 1.0]` (default `0.5`) | `Float` | Extract quantile from a T-Digest state blob |

#### Direct approximate analytics

```sql
SELECT
  service,
  APPROX_COUNT_DISTINCT(user_id) AS unique_users,
  APPROX_PERCENTILE(latency_ms, 0.99) AS p99_ms,
  APPROX_TOP_K(country, 5) AS top_countries
FROM request_logs
GROUP BY service;
```

#### Multi-tier composable rollups (hourly → daily without rescanning raw rows)

```sql
-- 1. Materialize compact hourly sketch states
INSERT INTO hourly_rollup (day, hour, service, users_hll, latency_td)
SELECT
  day,
  hour,
  service,
  HLL_STATE(user_id),
  TDIGEST_STATE(latency_ms)
FROM request_logs
GROUP BY day, hour, service;

-- 2. Re-aggregate hourly states into exact-merge daily metrics
SELECT
  day,
  service,
  HLL_COUNT(HLL_MERGE(users_hll)) AS daily_unique_users,
  TDIGEST_QUANTILE(TDIGEST_MERGE(latency_td), 0.50) AS daily_p50_ms,
  TDIGEST_QUANTILE(TDIGEST_MERGE(latency_td), 0.99) AS daily_p99_ms
FROM hourly_rollup
GROUP BY day, service
ORDER BY day;
```

See [Probabilistic & Statistical Analytics](../data-models/probabilistic.md) for standalone `red.sketches` synopses (`CREATE HLL / SKETCH / FILTER`) vs inline Tier B SQL analytics.

## WITH EXPAND

`WITH EXPAND` triggers automatic discovery of related entities. When present, RedDB performs a secondary lookup after the initial query and includes graph neighbors and cross-referenced entities in the result set.

### Expand via Graph Edges

Perform a BFS traversal from every entity returned by the query. `DEPTH` controls how many hops to follow.

```sql
SELECT * FROM customers WHERE passport = $1 WITH EXPAND GRAPH DEPTH 2
```

### Expand via Cross-References

Include entities that share cross-referenced identifiers with the matched rows.

```sql
SELECT * FROM ANY WHERE name = $1 WITH EXPAND CROSS_REFS
```

### Expand All (Graph + Cross-Refs)

Combine both expansion strategies in a single pass.

```sql
SELECT * FROM hosts WITH EXPAND ALL
```

### Combine Graph and Cross-Refs Explicitly

```sql
SELECT * FROM users WITH EXPAND GRAPH, CROSS_REFS
```

> [!TIP]
> `WITH EXPAND ALL` is equivalent to `WITH EXPAND GRAPH, CROSS_REFS`. Use the explicit form when you need to set a `DEPTH` for the graph traversal.

## Query Explain

Get the execution plan without running the query:

```bash
grpcurl -plaintext \
  -d '{"query": "SELECT * FROM users WHERE age > $1", "params": [{"intValue": 21}]}' \
  127.0.0.1:55055 reddb.v1.RedDb/ExplainQuery
```

A plan needs the same rights as the statement it describes, whether you ask for
it with `EXPLAIN`, over gRPC or with `POST /query/explain`.

For mutating statements, `EXPLAIN <dml>` is plan-only. `EXPLAIN ANALYZE <dml>`
executes the statement inside a transaction that always aborts and returns real
counters such as `actual_rows` and `actual_ms`. RedDB never commits under
`EXPLAIN`, including over the PostgreSQL wire protocol.

To measure a scalar count on a table, run the query with its actual filter:

```sql
EXPLAIN ANALYZE SELECT COUNT(*) FROM events WHERE bucket = 0;
```

`actual_rows` counts output rows. An unindexed scan also reports `rows_examined`,
`rows_matched`, `resident_rows` and `decoded_rows`. A plan that bypasses that
scan returns NULL for these four fields. `logical_page_reads` includes repeated
requests for the same page. `page_cache_hits` counts reads served by the RedDB
pager cache, and `file_page_reads` counts page reads issued to the file, which
the operating system can serve from memory. All counters cover the synchronous
statement thread. Opening an embedded database can load rows before the statement
starts, so a count can examine resident rows with zero pager reads.

Tenant-scoped sessions, authenticated non-admin users and tables with row-level
security receive NULL for physical storage counters.

> [!NOTE]
> Row results include the public RedDB ID envelope fields `rid`, `collection`,
> `kind`, `tenant`, `created_at`, and `updated_at`. For ordinary table rows,
> `kind` is `row`. On a view, [ask for `rid` by name](views.md#the-rid-of-a-row).

See [SQL quotation rules and migration](sql-quoting.md) for double-quoted identifiers, single-quoted text, and unchanged JSON quoting.
