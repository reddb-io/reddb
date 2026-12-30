# INSERT

The `INSERT` statement adds new entities to a collection. RedDB supports inserting rows, native
time-series points, nodes, edges, vectors, documents, and KV pairs.

Prefer positional parameters for row values:

```ts
const sql = "INSERT INTO users (name, email, age, active) VALUES ($1, $2, $3, $4)";
const params = ["Alice", "alice@example.com", 30, true];
await db.query(sql, params);
```

The parameterized-query design is tracked in
[ADR #352](https://github.com/reddb-io/reddb/issues/352).

## SQL Syntax

```sql
INSERT INTO table_name (column1, column2, ...) VALUES (value1, value2, ...)
```

### Insert a Row

```sql
INSERT INTO users (name, email, age, active) VALUES ($1, $2, $3, $4)
```

Some column names are also SQL words, such as `path`, `level`, `key`, `data` or `group`.
**Write such a column name in double quotes everywhere, in `CREATE TABLE` and in every
`INSERT`:**

```sql
CREATE TABLE files ("path" TEXT, "level" INT);
INSERT INTO files ("path", "level") VALUES ('/a', 1);
```

### Converting a value before a write

RedDB applies a constant `CAST` before converting the result to the column
type. The example discards the fractional part first, then stores the
integer as text.

```sql
CREATE TABLE c (id INT, v TEXT);
INSERT INTO c (id, v) VALUES (1, CAST(2.9 AS INTEGER));
SELECT v FROM c;
```

The result is `'2'`. An `INT` column would store the number `2`.
The same conversion applies to `UPDATE` and `ON CONFLICT DO UPDATE`.
A failed conversion such as `CAST('x' AS INTEGER)` rejects the write even
when the destination is `TEXT`.

You can also bind a number. With `$1` bound to the number `3.9`, the following
statement changes the value in the example table to `'3'`.

```sql
UPDATE c SET v = CAST($1 AS INTEGER)
```

### Copying a decimal into another column

When you copy a `DECIMAL` to a `FLOAT` column, RedDB converts the numeric
value. A `TEXT` column keeps all four decimal places.

```sql
CREATE TABLE src (id INT, d DECIMAL, v FLOAT);
INSERT INTO src (id, d) VALUES (1, '1.5');
CREATE TABLE dst (id INT, v FLOAT, t TEXT);
INSERT INTO dst (id, v, t) SELECT id, d AS v, d AS t FROM src;
UPDATE src SET v = d;
SELECT v, t FROM dst;
SELECT v FROM src;
```

Both `v` columns hold `1.5`. The text in `dst.t` is `'1.5000'`. Keep the
original `DECIMAL` when you need exact decimal arithmetic. A `FLOAT` can
round other values. A direct copy to an `INT` column accepts `20.0000`
and rejects `1.5000`.

### Copying the rows of a table

`INSERT INTO ... SELECT` gives the values to the target by position. `SELECT *`
from a table stands for its declared columns, in the order of `CREATE TABLE`:

```sql
CREATE TABLE people (name TEXT, city TEXT);
INSERT INTO people (name, city) VALUES ('Ada', 'London');
CREATE TABLE people_copy (name TEXT, city TEXT, note TEXT);
INSERT INTO people_copy SELECT * FROM people;
```

Columns of the target that the `SELECT` has no value for, such as `note`, get
their default. Name the columns in the `SELECT` when the source is a `JOIN`, a
`UNION` or a collection without declared columns, such as documents, and when
rows have fields that the table does not declare.

### Multiple Rows

```sql
INSERT INTO users (name, email, age) VALUES
  ($1, $2, $3),
  ($4, $5, $6)
```

**Send up to 1,000 rows in one `INSERT`.** A statement can have at most 1 MiB of text and 65,536
values in all its rows together. A longer one is refused and stores nothing. Split it into
several.

For more rows at once, use [bulk insert](#bulk-insert). For vectors, see
[Insert vectors in batches](../data-models/vectors.md#insert-vectors-in-batches).

### Get or Create a Row

Use a primary key or unique constraint to return either the inserted row or the
existing row in one statement.

```sql
INSERT INTO accounts (email, name) VALUES ($1, $2)
ON CONFLICT (email) DO SELECT RETURNING rid, email, name;
```

This form takes one relational row and requires an explicit conflict target and
a RETURNING projection. Both outcomes return one row. A conflict leaves the
existing row unchanged and emits no change event. The caller needs insert and
read permission, including access to the conflict and returned columns.
PostgreSQL wire clients use text results for this statement.

If a concurrent transaction still owns the key, retry after it commits or
rolls back. In an explicit transaction whose snapshot cannot see the
conflicting row, restart the transaction before retrying.

### Insert a Native Time-Series Point

If the target collection was declared with `CREATE TIMESERIES`, a plain `INSERT INTO` writes native
time-series points instead of table rows.

```sql
CREATE TIMESERIES cpu_metrics RETENTION 7 d

INSERT INTO cpu_metrics (metric, value, tags, timestamp)
  VALUES ($1, $2, $3, $4)
```

Supported columns for native time-series inserts:

| Column | Required | Notes |
|:-------|:---------|:------|
| `metric` | Yes | Series name |
| `value` | Yes | Numeric sample |
| `tags` | No | Inline object literal or JSON object text |
| `timestamp` / `timestamp_ns` / `time` | No | Unix timestamp in nanoseconds; omit to auto-generate |

Exactly one timestamp alias may be provided per row.

## API Insert (All Entity Types)

### Row

```bash
curl -X POST http://127.0.0.1:5000/collections/users/rows \
  -H 'content-type: application/json' \
  -d '{"fields": {"name": "Alice", "email": "alice@example.com", "age": 30}}'
```

### Node

```bash
curl -X POST http://127.0.0.1:5000/collections/graph/nodes \
  -H 'content-type: application/json' \
  -d '{
    "label": "alice",
    "node_type": "person",
    "properties": {"name": "Alice", "dept": "eng"}
  }'
```

### Edge

```bash
curl -X POST http://127.0.0.1:5000/collections/graph/edges \
  -H 'content-type: application/json' \
  -d '{
    "label": "FOLLOWS",
    "from": 1024,
    "to": 1025,
    "weight": 1.0
  }'
```

### Vector

```bash
curl -X POST http://127.0.0.1:5000/collections/embeddings/vectors \
  -H 'content-type: application/json' \
  -d '{
    "dense": [0.12, 0.91, 0.44],
    "content": "vector content text",
    "metadata": {"source": "api"}
  }'
```

### Document

```bash
curl -X POST http://127.0.0.1:5000/collections/logs/documents \
  -H 'content-type: application/json' \
  -d '{
    "body": {"event": "login", "user_id": "u123"},
    "metadata": {"env": "prod"}
  }'
```

## Bulk Insert

For high-throughput ingestion, use the bulk endpoints:

```bash
# Bulk rows
curl -X POST http://127.0.0.1:5000/collections/users/bulk/rows \
  -H 'content-type: application/json' \
  -d '{
    "items": [
      {"fields": {"name": "Alice", "age": 30}},
      {"fields": {"name": "Bob", "age": 25}}
    ]
  }'

# Bulk nodes
curl -X POST http://127.0.0.1:5000/collections/graph/bulk/nodes \
  -H 'content-type: application/json' \
  -d '{
    "items": [
      {"label": "alice", "node_type": "person"},
      {"label": "bob", "node_type": "person"}
    ]
  }'

# Bulk vectors
curl -X POST http://127.0.0.1:5000/collections/embeddings/bulk/vectors \
  -H 'content-type: application/json' \
  -d '{
    "items": [
      {"dense": [0.1, 0.2, 0.3], "content": "Doc A"},
      {"dense": [0.4, 0.5, 0.6], "content": "Doc B"}
    ]
  }'
```

### Large imports

- **Use [bulk requests](#bulk-insert) with 10,000 rows or fewer.** One `INSERT` has
  [a limit for its text](#multiple-rows).
- **During a large import, run `POST /checkpoint` now and then, and once at the end.** Otherwise
  the server may stop saving in the background: memory, log and files grow, and the start after
  a crash takes long. Do this while no other client updates data.
- **A CSV file on the server's disk** can be loaded with [`COPY`](./maintenance.md#csv-import--copy).

**For a large file, use `/bulk/rows`.** Scripts for a [file with JSON lines](../api/ingest.md#large-files)
and a [CSV file](../api/ingest.md#a-csv-file).

### Bulk Insert with AUTO EMBED

Add `auto_embed` to the bulk rows body to generate embeddings for all rows in one provider batch call. The engine embeds before inserting, so a provider failure leaves the collection untouched.

```bash
curl -X POST http://127.0.0.1:5000/collections/articles/bulk/rows \
  -H 'content-type: application/json' \
  -d '{
    "items": [
      {"fields": {"id": 1, "title": "hello world"}},
      {"fields": {"id": 2, "title": "another document"}}
    ],
    "auto_embed": {
      "provider": "openai",
      "fields": ["title"],
      "model": "text-embedding-3-small"
    }
  }'
```

Response: `{"ok": true, "created_count": 2, "embedded_count": 2, "provider_requests": 1}`

## gRPC Bulk Insert

```bash
grpcurl -plaintext \
  -d '{
    "collection": "users",
    "payloadJson": [
      "{\"fields\":{\"name\":\"Alice\",\"age\":30}}",
      "{\"fields\":{\"name\":\"Bob\",\"age\":25}}"
    ]
  }' \
  127.0.0.1:55055 reddb.v1.RedDb/BulkCreateRows
```

## WITH Clauses

You can attach expiration and metadata to inserted entities using `WITH` clauses. These are the structured alternative to the old approach of setting `_ttl` or `_ttl_ms` as regular columns.

### Syntax

```sql
INSERT INTO table_name (columns) VALUES (values) [WITH TTL duration] [WITH EXPIRES AT timestamp] [WITH METADATA (key = 'value', ...)] [WITH AUTO EMBED (fields) USING provider]
```

### WITH TTL

Sets a relative expiration on the entity. After the specified duration, RedDB automatically removes the entity. Supported units: `ms` (milliseconds), `s` (seconds), `m` (minutes), `h` (hours), `d` (days).

```sql
INSERT INTO sessions (token, user_id) VALUES ($1, $2) WITH TTL 1 h
INSERT INTO cache ("key", value) VALUES ($1, $2) WITH TTL 30 m
```

### WITH EXPIRES AT

Sets an absolute expiration using a Unix timestamp in milliseconds. The entity is removed when the system clock passes this timestamp.

```sql
INSERT INTO events (name) VALUES ($1) WITH EXPIRES AT 1735689600000
```

### WITH METADATA

Attaches structured key-value metadata to the entity. Metadata is stored separately from the entity fields and can be used for filtering, auditing, or routing.

```sql
INSERT INTO events (name) VALUES ($1) WITH METADATA (priority = 'high', source = 'web')
```

### Combining WITH Clauses

You can chain multiple `WITH` clauses on a single statement:

```sql
INSERT INTO sessions (token) VALUES ($1) WITH TTL 1 h WITH METADATA (source = 'mobile')
```

### WITH AUTO EMBED

Automatically generates a vector embedding for one or more text fields at insert time. RedDB sends the field value to the configured provider, stores the resulting vector alongside the entity, and makes it available for similarity search.

```sql
-- Auto-embed with different providers
INSERT INTO articles (title, body) VALUES ($1, $2)
  WITH AUTO EMBED (body) USING openai

INSERT INTO docs (content) VALUES ($1)
  WITH AUTO EMBED (content) USING ollama MODEL 'nomic-embed-text'
```

| Parameter | Required | Description |
|:----------|:---------|:------------|
| `(field, ...)` | Yes | Fields whose values are embedded |
| `USING provider` | No | Embedding provider (`openai`, `groq`, `ollama`, `anthropic`) |
| `MODEL 'name'` | No | Specific embedding model (provider-dependent) |

You can combine `WITH AUTO EMBED` with other `WITH` clauses:

```sql
INSERT INTO logs (message) VALUES ($1)
  WITH AUTO EMBED (message) USING openai
  WITH TTL 30 d
  WITH METADATA (severity = 'high')
```

> [!TIP]
> Prefer `WITH TTL` and `WITH EXPIRES AT` over setting `_ttl` or `_ttl_ms` as column values. The `WITH` syntax is clearer, validated at parse time, and keeps expiration concerns separate from your data fields. If the table declares a column with one of these names, the value is stored in that column and sets no lifetime.

## Response

Single insert:

```json
{
  "ok": true,
  "id": 1,
  "entity": {
    "rid": 1,
    "collection": "users",
    "kind": "row",
    "tenant": null,
    "created_at": 1760000000000,
    "updated_at": 1760000000000
  }
}
```

Bulk insert:

```json
{
  "ok": true,
  "count": 2,
  "items": [
    {"ok": true, "id": 1},
    {"ok": true, "id": 2}
  ]
}
```

> [!TIP]
> Collections are created automatically on first insert for generic row-style data. In a cluster,
> create the table first and write only with SQL over `POST /query`. Model-specific
> collections such as `CREATE TIMESERIES` and `CREATE QUEUE` should still be declared explicitly so
> RedDB can enforce the correct native semantics.

<!-- contract-matrix:begin -->
## Public-surface support

> Generated from [`docs/legacy/conformance/public-surface-contract-matrix.json`](/docs/legacy/conformance/public-surface-contract-matrix.json) by `scripts/docs/gen-docs-from-matrix.mjs`. Do not edit between the markers by hand — run `node scripts/docs/gen-docs-from-matrix.mjs --write`. The matrix is the source of truth; this block can never claim more than it, and CI (`docs-matrix`) fails on drift.
>
> The public promises this document makes, and the status of each surface.

| Promise | sql | http | redwire | grpc | driver_helpers |
| --- | --- | --- | --- | --- | --- |
| **PSC-004** — INSERT creates rows, documents, and native timeseries points. | ✅ supported | ✅ supported | ⚠️ partial | ✅ supported | ✅ supported |
| **PSC-006** — Timeseries stores timestamped metrics with tags and supports query/readback. | ✅ supported | ⚠️ partial | ❌ unsupported | ❌ unsupported | ⚠️ partial |

_Status legend: ✅ supported · ⚠️ partial (known gaps) · ❌ unsupported._
<!-- contract-matrix:end -->
