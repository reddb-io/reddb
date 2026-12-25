# Maintenance & DDL Extras

Grab-bag of PG-compatible commands that don't fit other doc pages:
`VACUUM`, `ANALYZE`, schemas, sequences, JSON functions, CSV import.

## VACUUM & ANALYZE

### VACUUM

Removes old row versions that no running transaction needs, and refreshes
the planner statistics. `FULL` also compacts the stored data.

A standalone server removes old row versions by itself, a little at a time,
unless `runtime.mvcc.autovacuum.enabled` is `false`. So it doesn't need this
command as a routine step. A primary or a replica doesn't remove them by itself.

Nodes and edges that a transaction deleted stay on the disk for now, also after
`VACUUM`. Queries don't return them.

```sql
VACUUM;             -- every collection
VACUUM users;        -- just users
VACUUM FULL users;   -- also compact the stored data
```

### ANALYZE

Refreshes histograms, null counts, and distinct estimates the planner
uses for cost calculation. Run after bulk imports, large deletes, or
whenever you notice plan regressions.

```sql
ANALYZE;             -- every collection
ANALYZE users;        -- just users
```

## Schemas

Logical namespacing over collections. PG-style `schema.table`
references.

```sql
CREATE SCHEMA app;
CREATE SCHEMA IF NOT EXISTS reporting;

CREATE TABLE app.users (id INT, email TEXT);
CREATE TABLE reporting.daily_kpi (...);

SELECT * FROM app.users;

DROP SCHEMA reporting;
DROP SCHEMA IF EXISTS staging CASCADE;  -- CASCADE accepted; tables untouched
```

Schemas are persisted as `schema.{name}` keys in `red.config` and survive
restart. Only `CREATE SCHEMA` and `DROP SCHEMA` change these keys: `SET CONFIG`
refuses every key below `schema`.

## Sequences

```sql
CREATE SEQUENCE order_id_seq START 1000 INCREMENT 1;
CREATE SEQUENCE IF NOT EXISTS invoice_seq;

DROP SEQUENCE order_id_seq;
```

Defaults when omitted: `START 1`, `INCREMENT 1`.

**Reading numbers from a sequence with `nextval` and `currval` is not available yet.** To number
rows, use a `SERIAL` column:

```sql
CREATE TABLE invoices (id SERIAL PRIMARY KEY, customer TEXT);
INSERT INTO invoices (customer) VALUES ('Ana'), ('Bia') RETURNING id;
-- 1, 2
```

## JSON functions

Inline JSON path queries without leaving SQL. Reuses the internal
JSONPath DSL parser.

| Function | Returns |
|----------|---------|
| `json_parse(text)` | JSON value parsed from text; invalid input errors |
| `json_extract(json, '$.path')` | Value at path, or NULL |
| `json_set(json, '$.path', value)` | Mutated JSON with path set |
| `json_array_length(json)` | Integer length of top-level array |
| `json_path_query(json, path)` | Matching subtree |

```sql
SELECT json_extract(json_parse(payload_text), '$.user.email') AS email
FROM events;

SELECT json_extract(payload, '$.user.email') AS email
FROM events
WHERE json_array_length(payload->'tags') > 0;

UPDATE users
SET profile = json_set(profile, '$.verified', true)
WHERE id = 42;
```

Paths follow the JSONPath subset documented in the DSL reference:
`$.field`, `$.arr[0]`, `$..recursive`, `$[*]`.

## CSV Import / COPY

`COPY` reads a file on the server's disk:

```sql
COPY users FROM '/srv/import/users.csv' WITH (FORMAT csv, HEADER true);
```

- It uses the types and the rules of the table, like `INSERT`.
- Without a header, the values go to the columns of the table in their order.
- If a row has too many or too few values, the whole file is refused and nothing is stored.
- The rows are stored in batches of 2,000. If a batch is refused, for example because of a
  duplicate, the error says how many rows are stored. Between `BEGIN` and `ROLLBACK`, none stay.

**Is the file on another computer?** Load it with [this script](../api/ingest.md#a-csv-file). It
sends the rows over HTTP.

A PostgreSQL client can also send the file. This way uses the rules and the types of the table:

```sql
COPY users (id, name, email) FROM STDIN WITH (FORMAT csv, HEADER true);
```

- Always write the names of the columns, in the order of the file.
- Send at most 10,000 rows at once.
- Don't use it in a [cluster](../reference/limitations.md#known-issues).

**Set `REDDB_COPY_IMPORT_ROOT` to an empty folder on every server.** Without it, an admin without
a tenant can read any file that the server can read with `COPY ... FROM '<file>'`, including
files with passwords.

## Session functions (quick reference)

Session-scoped scalars that policies and views use:

| Function | Returns |
|----------|---------|
| `CURRENT_USER()` / `SESSION_USER()` / `USER` | Authenticated username |
| `CURRENT_ROLE()` | Role name |
| `CURRENT_TENANT()` | Session tenant id |
| `NOW()` / `CURRENT_TIMESTAMP` | Current UTC timestamp |
| `CURRENT_DATE` | Current UTC date |
| `CURRENT_TIME` | Current UTC time as a `TIME` value: milliseconds since midnight, displayed as `HH:MM:SS` |

All are marked `Volatile` in the function catalog — the planner does
not constant-fold them across rows.

## See also

- [Transactions](transactions.md)
- [Row Level Security](../security/rls.md)
- [Multi-Tenancy](../security/multi-tenancy.md)
- [CLI Reference](../api/cli.md)
