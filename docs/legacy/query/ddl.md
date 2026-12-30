# DDL

RedDB DDL is collection-first. A collection is the named container, and its core model
(`table`, `document`, `kv`, `graph`, `vector`, `time_series`, `queue`, or `stream`,
plus model-scoped profiles `ledger`, `config`, `vault`, `tree`, and `metrics` per ADR 0087)
decides which typed DDL forms and traits are valid. `CollectionModel::Mixed` is retired.

Use typed DDL when the caller knows the model and wants mismatch protection. Use
polymorphic DDL when an administrative workflow already resolved the target as a
collection and should dispatch through the catalog.

## Quickstart

```sql
CREATE TABLE users (id INT, email TEXT)
CREATE COLLECTION event_log KIND stream
CREATE COLLECTION audit_chain KIND ledger
CREATE QUEUE user_jobs WORK
CREATE TIMESERIES cpu_metrics RETENTION 7 d

TRUNCATE TABLE users
TRUNCATE QUEUE user_jobs
TRUNCATE COLLECTION cpu_metrics

DROP TABLE IF EXISTS users
DROP COLLECTION IF EXISTS event_log
DROP COLLECTION IF EXISTS cpu_metrics
```

`TRUNCATE` removes all entities while preserving the collection contract and
indexes. `DROP` removes the collection, its contract, and collection-scoped
indexes. `IF EXISTS` makes missing targets a no-op success for both `DROP` and
`TRUNCATE`.

Both remove the data at once, so they are errors
[inside a transaction](./transactions.md#statements-outside-a-transaction). Only `TRUNCATE QUEUE`
works there.

## Coverage

| Model (+ Profile) | DROP | TRUNCATE | CREATE | ALTER |
|---|---|---|---|---|
| Collection (polymorphic) | `DROP COLLECTION [IF EXISTS] name` | `TRUNCATE COLLECTION [IF EXISTS] name` | `CREATE COLLECTION [IF NOT EXISTS] name KIND stream\|ledger\|blockchain\|vector.turbo\|document\|graph\|metrics ...` | `ALTER COLLECTION name SET DESCRIPTION 'text'`, `SET RETENTION <duration>`, signer updates (`ADD\|REVOKE SIGNER`) |
| Table (`standard` / `ledger`) | `DROP TABLE [IF EXISTS] name` | `TRUNCATE TABLE [IF EXISTS] name` | `CREATE TABLE [IF NOT EXISTS] name (...) [APPEND ONLY] [WITH TTL ...]`; `CREATE COLLECTION name KIND ledger\|blockchain [SIGNED_BY (...)]` | `ALTER TABLE name ...` |
| Document | `DROP DOCUMENT [IF EXISTS] name` | `TRUNCATE DOCUMENT [IF EXISTS] name` | `CREATE DOCUMENT [IF NOT EXISTS] name` (or implicit on document insert) | `ALTER COLLECTION name ...` |
| Key-value (`standard` / `config` / `vault`) | `DROP KV [IF EXISTS] name` | `TRUNCATE KV [IF EXISTS] name` | `CREATE KV name`, `CREATE CONFIG name`, `CREATE VAULT name` (or implicit on KV writes) | `ALTER COLLECTION name ...` |
| Graph (`standard` / `tree`) | `DROP GRAPH [IF EXISTS] name` | `TRUNCATE GRAPH [IF EXISTS] name` | `CREATE GRAPH [IF NOT EXISTS] name [WITH ANALYTICS (...)]`, `CREATE TREE name IN graph ROOT LABEL label MAX_CHILDREN n` | `ALTER COLLECTION name ...` |
| Vector (`standard` / `turbo`) | `DROP VECTOR [IF EXISTS] name` | `TRUNCATE VECTOR [IF EXISTS] name` | `CREATE VECTOR name DIM n [METRIC cosine\|l2\|inner_product]`; `CREATE COLLECTION name KIND vector.turbo DIM n [METRIC ...]` | `ALTER COLLECTION name ...` |
| Time-series (`standard` / `metrics`) | `DROP TIMESERIES [IF EXISTS] name` | `TRUNCATE TIMESERIES [IF EXISTS] name` | `CREATE TIMESERIES name [RETENTION ...]`, `CREATE METRICS name`, `CREATE HYPERTABLE name TIME_COLUMN ts CHUNK_INTERVAL '...' [RETENTION ...]` | None for retention: set `RETENTION` when you create it |
| Queue | `DROP QUEUE [IF EXISTS] name` | `TRUNCATE QUEUE [IF EXISTS] name` | `CREATE QUEUE [IF NOT EXISTS] name [WORK\|FANOUT] ...` | `ALTER QUEUE name SET MODE WORK\|FANOUT` |
| Stream | `DROP STREAM [IF EXISTS] name` / `DROP COLLECTION` | `TRUNCATE STREAM [IF EXISTS] name` / `TRUNCATE COLLECTION` | `CREATE STREAM [IF NOT EXISTS] name [PARTITIONS n] [RETENTION dur] [MAX_EVENTS n] [MAX_BYTES sz] [CLEANUP DELETE\|COMPACT\|COMPACT_DELETE] [DEDUP_WINDOW dur]` or `CREATE COLLECTION name KIND stream` | `ALTER STREAM name SET\|UNSET ...` / `ALTER COLLECTION name SET RETENTION <duration>` |
| Index | `DROP INDEX [IF EXISTS] name ON collection` | Not applicable | `CREATE INDEX [IF NOT EXISTS] name ON collection (...)` | Rebuild/enable operations are artifact management |
| View | `DROP VIEW [IF EXISTS] name` | Not applicable | `CREATE VIEW name AS ...` | `CREATE OR REPLACE VIEW name AS ...` |
| Schema | `DROP SCHEMA [IF EXISTS] name [CASCADE]` | Not applicable | `CREATE SCHEMA [IF NOT EXISTS] name` | Not model-specific |
| Sequence | `DROP SEQUENCE [IF EXISTS] name` | Not applicable | `CREATE SEQUENCE [IF NOT EXISTS] name ...` | Not model-specific |
| Standalone sketches (`red.sketches`, Layer 4) | `DROP HLL\|SKETCH\|FILTER [IF EXISTS] name` | Not applicable | `CREATE HLL\|SKETCH\|FILTER ...` (persisted in `red.sketches.state`, not `red.collections`) | Command-specific (`HLL ADD`, `SKETCH ADD`, `FILTER ADD/DELETE`) |

The collection-model rows are the canonical DDL surface for persisted user data.
The remaining rows are supporting database objects that participate in the same
parser and authorization surface but are not collection entities.

## Collection descriptions

`ALTER COLLECTION name SET DESCRIPTION 'text'` works across collection models.
Declared attributes use `ALTER COLLECTION name ALTER COLUMN attribute SET
DESCRIPTION 'text'`. `CREATE TABLE` accepts `DESCRIPTION 'text'` on each
declared column and `WITH (DESCRIPTION = 'text')` for the collection.
`CREATE COLLECTION name KIND document DESCRIPTION 'text'` and keyed creation
forms such as `CREATE GRAPH name DESCRIPTION 'text'` accept a collection
description as well.

Set `ai.collection_descriptions.auto_enrich = true` in `red.config` to request
background suggestions after successful collection creation or alteration. The
default is `false`; a configured inference provider supplies the AI call.
Generated descriptions never replace manual ones and are marked by
`description_generated` in `red.collections` and `red.columns`.

## `NOT NULL` on a table with rows

A column can become `NOT NULL` only if every row has a value in it. Otherwise the statement is an
error and changes nothing. The message says how many rows have none:

```sql
ALTER TABLE orders ALTER COLUMN status SET NOT NULL;
-- column 'status' in 'orders' can't be NOT NULL: 2 rows have no value in it. Give them a value first

UPDATE orders SET status = 'new' WHERE status IS NULL;
ALTER TABLE orders ALTER COLUMN status SET NOT NULL;
```

A new `NOT NULL` column needs a `DEFAULT` if the table has rows. The existing rows get that value:

```sql
ALTER TABLE orders ADD COLUMN status TEXT NOT NULL DEFAULT 'new';
```

Over the PostgreSQL protocol, both errors have the code `23502`, as has an `INSERT` or `UPDATE`
without a value.

If an open transaction has changed a row that has no value in the column, the statement is an
error too, with `has uncommitted rows`. Run it again when that transaction has ended.

## Typed vs Polymorphic

Typed DDL validates the catalog model before mutation:

```sql
DROP TABLE users
TRUNCATE VECTOR embeddings
DROP QUEUE IF EXISTS user_jobs
```

If `user_jobs` is a queue, `DROP TABLE user_jobs` fails with a model mismatch
instead of deleting the queue.

Polymorphic DDL resolves the target through `red.collections` and dispatches to
the correct typed implementation:

```sql
DROP COLLECTION users
TRUNCATE COLLECTION IF EXISTS embeddings
```

Use polymorphic DDL for admin tools, migrations, and cleanup jobs that operate
over catalog rows rather than hard-coded models.

## Streams, Ledgers, and TurboQuant Contracts (`CREATE COLLECTION ... KIND`)

`CREATE COLLECTION` constructs specialized collection contracts directly in `CollectionContract` (retiring legacy hidden `red.config` kind markers):

```sql
-- Durable append-only ordered stream (auto-timestamps + append_only trait)
CREATE COLLECTION event_log KIND stream;
ALTER COLLECTION event_log SET RETENTION 7 d;

-- Hash-chained immutable ledger (Table model, profile = 'ledger', append_only trait)
CREATE COLLECTION audit_chain KIND ledger;
-- Alias: KIND blockchain, with optional Ed25519 signer allowlist:
CREATE COLLECTION signed_ledger KIND blockchain SIGNED_BY ('<64-char-hex-ed25519-pubkey>');

-- TurboQuant vector collection (Vector model, traits includes 'turbo')
CREATE COLLECTION fast_embeddings KIND vector.turbo DIM 384 METRIC cosine;
```

Inspect the resulting `(model, profile, traits)` triple in `red.collections`:

```sql
SELECT name, model, profile, traits FROM red.collections WHERE internal = false;
```

## Universal TTL and Retention (`WITH TTL` / `RETENTION`)

Under ADR 0087, TTL and retention attach orthogonally as Layer 2 traits on `CollectionContract` (`ttl` and `retention` in `red.collections.traits`) with model-appropriate physical execution:

```sql
-- Collection default TTL
CREATE TABLE sessions (token TEXT NOT NULL, user_id TEXT NOT NULL) WITH TTL 60m;

-- Per-entity TTL / absolute expiry
INSERT INTO sessions (token, user_id) VALUES ('tok_1', 'u_1') WITH TTL 15m;
INSERT INTO sessions (token, user_id) VALUES ('tok_2', 'u_2') WITH EXPIRES AT 1798761600000;

-- Declarative retention on tables and streams
ALTER TABLE events SET RETENTION 30 DAYS ON occurred_at;
ALTER COLLECTION event_log SET RETENTION 7 d;

-- Time series: set it at creation, counted from the insertion of each point
CREATE TIMESERIES sensor_data RETENTION 90 d;
```

Model-specific invariants enforced by the runtime:

- **Point-expiring models (`Table(Standard)`, `Document`, `KV(Standard)`, `Graph`, `Vector`, `Queue`)**: expired entities are hidden immediately on read and reclaimed by the bounded deadline sweeper (zero overhead for non-expiring items).
- **`Graph` edge cascade**: when a `GraphNode` expires, the sweeper cascades deletion to all incident `GraphEdge`s so dangling edges never accumulate.
- **`Table(Ledger)` rejects TTL/retention**: both collection-level `WITH TTL` at DDL time and per-row `WITH TTL` / `WITH EXPIRES AT` at DML time fail with `InvalidOperation` because deleting a middle block would break the cryptographic hash chain.
- **`TimeSeries` & `Stream`**: a time series deletes expired points in the background, and streams sweep expired entries by retention window.
- **`Hypertable`**: with `CREATE HYPERTABLE … RETENTION`, rows are deleted in the background, counted from their insertion. A `TTL` deletes nothing. See [Expiry and Retention](../data-models/partition-ttl.md).
- **Cluster mode (Range-Owner-only sweeps)**: only the current range owner executes TTL sweeps and stream retention pruning, replicating the resulting deletes/truncations to hot mirrors. Mirrors never sweep independently.

## AI policy options

`CREATE TABLE ... WITH (...)` accepts per-collection AI policy clauses next to
`tenant_by` and `append_only`:

```sql
CREATE TABLE articles (id INT, title TEXT, body TEXT)
WITH (
  EMBED (fields = ('title', 'body'), provider = 'openai', model = 'text-embedding-3-small')
)
```

| Clause | Purpose | Status |
|---|---|---|
| `EMBED (...)` | Auto-embed declared fields over CDC | Available |
| `MODERATE (...)` | Content-moderation gate | Parses + persists; enforcement planned |
| `VISION (...)` | Image understanding from a reference field | Parses + persists; enforcement planned |

Each clause is validated against the provider modality matrix at `CREATE TABLE`
time, so a provider that cannot serve the requested modality is rejected up
front. See [Per-collection AI policy](ai-policy.md) for full grammar and
semantics.

## DROP Forms

```sql
DROP TABLE users
DROP GRAPH identity
DROP VECTOR notes
DROP DOCUMENT logs
DROP TIMESERIES metrics
DROP KV settings
DROP QUEUE tasks
DROP COLLECTION users

DROP TABLE IF EXISTS users
DROP COLLECTION IF EXISTS users
```

`DROP COLLECTION` is polymorphic. It deletes whichever model the catalog records
for the collection. Typed `DROP` only deletes when the model matches.

On an event-enabled collection, `DROP` emits one `collection_dropped` event with
`final_entities_count` before removing the source collection. Event queues are
preserved so consumers can drain pending messages.

## TRUNCATE Forms

```sql
TRUNCATE TABLE users
TRUNCATE GRAPH identity
TRUNCATE VECTOR notes
TRUNCATE DOCUMENT logs
TRUNCATE TIMESERIES metrics
TRUNCATE KV settings
TRUNCATE QUEUE tasks
TRUNCATE COLLECTION users

TRUNCATE TABLE IF EXISTS users
TRUNCATE COLLECTION IF EXISTS users
```

`TRUNCATE COLLECTION` is polymorphic. It preserves the collection contract,
declared columns, queue configuration, and collection-scoped indexes while
removing entities.

`TRUNCATE QUEUE tasks` is the canonical queue-emptying DDL. `QUEUE PURGE tasks`
remains a backward-compatible queue command alias and uses the same executor.

On an event-enabled collection, `TRUNCATE` emits one `truncate` event with
`entities_count`. It does not emit one delete event per entity.

## Authorization

In legacy role mode, `DROP` and `TRUNCATE` require a write-capable role. In IAM
mode, they also require explicit policy authorization on the resolved collection:

```sql
CREATE POLICY 'ddl-drop-users' AS '{"id":"ddl-drop-users","version":1,"statements":[{"effect":"allow","actions":["drop"],"resources":["collection:users"]}]}'
CREATE POLICY 'ddl-truncate-deny' AS '{"id":"ddl-truncate-deny","version":1,"statements":[{"effect":"deny","actions":["truncate"],"resources":["collection:users"]}]}'
SIMULATE alice ACTION drop ON 'collection:users'
```

For polymorphic `DROP COLLECTION` and `TRUNCATE COLLECTION`, missing-collection
resolution happens before the privilege decision; an absent collection reports a
not-found or `IF EXISTS` no-op rather than a policy denial.

## External Comparisons

| System | Drop | Empty while keeping definition | Polymorphic model dispatch |
|---|---|---|---|
| PostgreSQL | `DROP TABLE users` removes a table definition and data. | `TRUNCATE TABLE users` removes rows and keeps schema/index definitions. | No generic collection model; object type is part of the command. |
| MySQL | `DROP TABLE users` removes table metadata and data. | `TRUNCATE TABLE users` recreates/empties the table-like object and resets storage-dependent counters. | No generic collection model. |
| MongoDB | `db.collection.drop()` removes one collection. | `deleteMany({})` removes documents while keeping the collection; there is no SQL-style `TRUNCATE COLLECTION`. | Collection names are document collections; typed graph/vector/queue dispatch is outside the core command. |
| RedDB | Typed `DROP` plus polymorphic `DROP COLLECTION`. | Typed `TRUNCATE` plus polymorphic `TRUNCATE COLLECTION`; queues use `TRUNCATE QUEUE`. | Yes. The catalog model in `red.collections` selects the implementation. |

## Conformance Cases

The parser conformance corpus pins the DDL forms documented here:

```sql
DROP TABLE users
DROP GRAPH identity
DROP VECTOR notes
DROP DOCUMENT logs
DROP TIMESERIES metrics
DROP KV settings
DROP QUEUE tasks
DROP COLLECTION users
DROP COLLECTION IF EXISTS missing

TRUNCATE TABLE users
TRUNCATE GRAPH identity
TRUNCATE VECTOR notes
TRUNCATE DOCUMENT logs
TRUNCATE DOCUMENT IF EXISTS logs
TRUNCATE TIMESERIES metrics
TRUNCATE KV settings
TRUNCATE QUEUE tasks
TRUNCATE COLLECTION IF EXISTS users

QUEUE PURGE tasks

CREATE POLICY 'ddl-drop-users' AS '{"id":"ddl-drop-users","version":1,"statements":[{"effect":"allow","actions":["drop"],"resources":["collection:users"]}]}'
CREATE POLICY 'ddl-truncate-deny' AS '{"id":"ddl-truncate-deny","version":1,"statements":[{"effect":"deny","actions":["truncate"],"resources":["collection:users"]}]}'
SIMULATE alice ACTION drop ON 'collection:users'
```

## See Also

- [Data model overview](../data-models/overview.md)
- [`red.collections` schema reference](../reference/red-schema.md#redcollections)
- [Policies](../security/policies.md)
- [Event subscriptions](events.md)
- [Queues](../data-models/queues.md)
- [CREATE TABLE](create-table.md)
- [CREATE INDEX](create-index.md)
- [Maintenance and DDL extras](maintenance.md)
