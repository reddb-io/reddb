# Tables & Rows

Tables are the structured, relational face of RedDB. Each row is an entity with typed fields, stored in a named collection.

## SQL First

If you are thinking in SQL, tables are the most direct RedDB model.

Typical flow:

```sql
CREATE TABLE users (
  name Text NOT NULL,
  email Text,
  age Integer,
  active Boolean DEFAULT true
)

INSERT INTO users (name, email, age, active)
VALUES ('Alice', 'alice@example.com', 30, true)

SELECT name, email, age
FROM users
WHERE age >= 21 AND active = true
ORDER BY name
LIMIT 10

UPDATE users
SET age = 31
WHERE name = 'Alice'

DELETE FROM users
WHERE active = false
```

## Creating Rows

<!-- tabs:start -->

#### **HTTP**

```bash
curl -X POST http://127.0.0.1:5000/collections/users/rows \
  -H 'content-type: application/json' \
  -d '{
    "fields": {
      "name": "Alice",
      "email": "alice@example.com",
      "age": 30,
      "active": true
    }
  }'
```

#### **gRPC**

```bash
grpcurl -plaintext \
  -d '{
    "collection": "users",
    "payloadJson": "{\"fields\":{\"name\":\"Alice\",\"email\":\"alice@example.com\",\"age\":30,\"active\":true}}"
  }' \
  127.0.0.1:55055 reddb.v1.RedDb/CreateRow
```

#### **Rust (Embedded)**

```rust
let id = db.row("users", vec![
    ("name", Value::Text("Alice".into())),
    ("email", Value::Text("alice@example.com".into())),
    ("age", Value::Integer(30)),
    ("active", Value::Boolean(true)),
]).save()?;
```

<!-- tabs:end -->

## Querying Rows

Use SQL-like syntax to query rows:

```sql
SELECT * FROM users WHERE age > 21 AND active = true ORDER BY name LIMIT 10
```

More examples:

```sql
SELECT name, email FROM users
```

```sql
SELECT * FROM users WHERE email IS NOT NULL ORDER BY age DESC LIMIT 20
```

```sql
SELECT * FROM users WHERE name LIKE '%ali%'
```

```sql
SELECT * FROM users WHERE age BETWEEN 18 AND 65
```

Via HTTP:

```bash
curl -X POST http://127.0.0.1:5000/query \
  -H 'content-type: application/json' \
  -d '{"query": "SELECT name, email FROM users WHERE age > 21 ORDER BY name"}'
```

## Updating Rows

```bash
curl -X PATCH http://127.0.0.1:5000/collections/users/entities/102 \
  -H 'content-type: application/json' \
  -d '{"fields": {"age": 31}}'
```

Or via SQL:

```sql
UPDATE users
SET age = 31
WHERE name = 'Alice'
RETURNING rid, age
```

```sql
UPDATE users
SET active = false, age += 1
WHERE rid = 102
RETURNING rid, active, age
```

Ordered batch update with deterministic tie-breaker:

```sql
UPDATE users
SET touched = true
WHERE active = true
ORDER BY priority DESC
LIMIT 100
RETURNING rid
```

`ORDER BY` requires `LIMIT` and accepts only top-level fields. When the order
key has ties and `rid` is not already in the order list, RedDB appends
`rid ASC` as the deterministic tie-breaker. Multi-row updates are atomic: if
any candidate fails authorization, RLS, arithmetic, or write, no candidate is
changed. Compound assignment (`+=`, `-=`, `*=`, `/=`, `%=`) requires an
existing, non-null numeric field. If `age` can be `NULL`, write `age = age + 1`
to keep it unknown. See [Updating nullable values](../query/update.md#updating-nullable-values).

## Deleting Rows

```bash
curl -X DELETE http://127.0.0.1:5000/collections/users/entities/102
```

Or via SQL:

```sql
DELETE FROM users WHERE rid = 102
```

```sql
DELETE FROM users WHERE active = false
```

## Creating Tables with DDL

If you want schema upfront instead of implicit collection creation:

```sql
CREATE TABLE hosts (
  ip IpAddr NOT NULL,
  hostname Text NOT NULL,
  os Text,
  critical Boolean DEFAULT false,
  last_seen Timestamp
)
```

```sql
CREATE TABLE sessions (
  token Text NOT NULL,
  user_id Text NOT NULL
) WITH TTL 60m
```

### Retention by a Table Column

Choose a declared temporal `NOT NULL` column to expire rows based on their
data. For example, if `events.occurred_at` is a timestamp:

```sql
ALTER TABLE events SET RETENTION 30 DAYS ON occurred_at;
```

At the deadline, rows stop appearing in queries even when the projection
omits the retention column. The background sweeper reclaims them in batches.
Older rows that predate the addition of the column stay visible until the
column has a value. A later `SET RETENTION` without `ON` updates the duration while keeping the
selected column. Tables with existing inferred policies keep their original
column resolution. Use `WITH TTL` for expiration based on the time the row was
inserted.

### Append-Only Tables & Hash-Chained Ledgers (`Table(Ledger)`)

When the table must reject `UPDATE` / `DELETE` at parse time (audit
logs, event histories), declare it append-only:

```sql
CREATE TABLE audit_log (id BIGINT, action TEXT) APPEND ONLY;
-- or: WITH (append_only = true)
```

For cryptographically hash-chained immutable ledgers (ADR 0087 `Table(Ledger)` profile), use `CREATE COLLECTION ... KIND ledger` (or the alias `KIND blockchain`, optionally with `SIGNED_BY (...)`):

```sql
CREATE COLLECTION financial_ledger KIND ledger;
-- Surfaced in red.collections with model = 'table', profile = 'ledger', traits = ['append_only']
```

> [!IMPORTANT]
> `Table(Ledger)` collections reject both collection-level `WITH TTL` and per-row `WITH TTL` / `WITH EXPIRES AT` at DDL and DML time because deleting a middle block breaks the cryptographic hash chain.

Any `UPDATE` / `DELETE` against an append-only or ledger table fails immediately with a
clear error pointing at the DDL. See
[Append-Only Tables](/data-models/append-only-tables.md) for the
full contract, RLS / RETURNING interactions, and when to pick this
vs Streams vs Time-Series.

## Bulk Insert

Insert many rows in a single request for better throughput:

```bash
curl -X POST http://127.0.0.1:5000/collections/users/bulk/rows \
  -H 'content-type: application/json' \
  -d '{
    "items": [
      {"fields": {"name": "Bob", "email": "bob@example.com", "age": 25}},
      {"fields": {"name": "Charlie", "email": "charlie@example.com", "age": 35}},
      {"fields": {"name": "Diana", "email": "diana@example.com", "age": 28}}
    ]
  }'
```

## Scanning

Paginate through all rows in a collection:

```bash
curl "http://127.0.0.1:5000/collections/users/scan?offset=0&limit=50"
```

If you prefer staying in SQL:

```sql
SELECT * FROM users ORDER BY rid ASC LIMIT 50 OFFSET 0
```

## Row Envelope

Every row returned by the query engine includes standard envelope fields:

| Field | Type | Description |
|:------|:-----|:------------|
| `rid` | `u64` | RedDB ID for the row item |
| `collection` | `string` | Collection name |
| `kind` | `string` | Always `"row"` for table rows |
| `tenant` | `string` / `null` | Tenant visible to the statement |
| `created_at` | timestamp/integer millis | Creation timestamp |
| `updated_at` | timestamp/integer millis | Last update timestamp |

`rid`, `collection`, `kind`, `tenant`, `created_at`, and `updated_at` are
reserved system fields. Do not use them as table column names.

## Column Types

Rows support all 48 data types in the RedDB type system. Fields are dynamically typed on insert but can be constrained with a schema definition. See [Type System Overview](/types/overview.md).

> [!NOTE]
> Collections are created implicitly on first insert. You can also create them explicitly with `CREATE TABLE` or the DDL API.
> In a cluster, create the table first and write only with SQL over `POST /query`.
