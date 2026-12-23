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
restart.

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

### COPY FROM

Reads a CSV file on the server and stores its rows like `INSERT`: with the declared types,
defaults, constraints, indexes, events and tenancy of the table. The table must exist, and the
file must be UTF-8.

```sql
COPY users FROM '/imports/users.csv' WITH (
  DELIMITER ',',
  HEADER true
);

COPY sales FROM '/imports/q1.psv' WITH (
  DELIMITER '|',
  HEADER true
);
```

`COPY FROM` reads a file of the server's host, so only an admin without a
tenant can use it. Set `REDDB_COPY_IMPORT_ROOT` to a folder to allow only files
inside it. We recommend this for every server: without it, `COPY FROM` can read
any file that the server can read, including files with passwords.

With `HEADER true`, the columns are matched by the names in the first line, so their order in
the file doesn't matter, and columns that are missing in the file get their default. Without a
header, the values go to the columns of the table in their declared order. Every row needs the
same number of values.

Values can be in double quotes. An empty value without quotes is `NULL`. `JSON` columns take JSON
text; `ARRAY` columns can't be loaded this way.

The whole file is read into memory and checked before the first row is stored, so a file with a
broken line changes nothing. The rows are then stored in batches of 2,000, and every batch commits
on its own. If a batch is refused, for example because of a duplicate, the error says how many rows
of the file are stored; the rest isn't. To store all rows or none, run `COPY` between `BEGIN` and
`COMMIT`, and send `ROLLBACK` after an error.

#### Large files

**Split a large file into parts of about 10,000 rows, each with the line of column names, and
run `POST /checkpoint` after each part.** In our test, such a part took about 5 seconds.

Over HTTP, a statement that takes longer than 30 seconds answers `503`, **but the import goes
on.** Don't send the file again, or its rows are stored twice. Run `SELECT COUNT(*)` until the
number stops growing, then compare it with the file.

[Sending the rows over HTTP](../api/ingest.md#large-files) was much faster: 10,000 rows took
0.2 seconds. It also works from another computer.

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
