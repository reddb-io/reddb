# PostgreSQL Wire Protocol

RedDB speaks PostgreSQL's v3 wire protocol so existing tools — psql,
pgAdmin, DBeaver, the JDBC driver, `pgx`, `asyncpg` — can connect
without any RedDB-specific client.

> [!WARNING]
> In a cluster, create the table first, and write with SQL. Calls without SQL
> [are refused there](../reference/limitations.md#known-issues).

## Starting the PG listener

```bash
red server --pg-bind 127.0.0.1:5432
```

Or bind alongside gRPC / HTTP:

```bash
red server \
  --bind       127.0.0.1:5000 \
  --grpc-bind  127.0.0.1:55055 \
  --pg-bind    127.0.0.1:5432
```

## Connecting from psql

```bash
psql -h 127.0.0.1 -p 5432 -U reddb reddb
```

Then any supported SQL:

```sql
CREATE TABLE users (id INT, email TEXT);
INSERT INTO users VALUES (1, 'a@b');
SELECT * FROM users;

BEGIN;
SAVEPOINT s1;
DELETE FROM users WHERE id = 1;
ROLLBACK TO SAVEPOINT s1;
COMMIT;
```

## Reads in a cluster

This is about a `SELECT` on one table in a cluster with several writing servers.

| | Every server has a copy of the whole table | A server has only a part of it |
|---|---|---|
| Outside a transaction | works | works |
| `BEGIN ISOLATION LEVEL READ COMMITTED` | works | works |
| `BEGIN` (it uses `REPEATABLE READ`), `SERIALIZABLE` | works for statements without parameters | refused with an error, except a read by key on the server that owns the row |

- **With parameters, use `READ COMMITTED` or no transaction.**
- After a refused read, send `ROLLBACK`.
- Writes between `BEGIN` and `COMMIT` are refused in a cluster.
- In a plain `BEGIN`, a read by key works, but a row that was confirmed a moment ago on another
  server can be missing for a short time. Use `READ COMMITTED` if you need it at once.
- **Many drivers send `BEGIN` themselves.** Set the isolation level of the driver to
  `READ COMMITTED`.

## Authentication

The PG listener verifies credentials against the same IAM auth store the
native transports use, so a statement executed over PG-Wire flows through the
identical policy gates — a principal denied `secret:read` by policy gets the
same denial over PG-Wire as over RedWire.

With an enabled auth store, the default password challenge uses
`AuthenticationCleartextPassword`. Configure `REDDB_PG_AUTH_METHOD=scram-sha-256`
to require SCRAM. With TLS and a supported certificate digest the listener also
offers SCRAM-SHA-256-PLUS. A client can require that channel binding. For a
server with an existing IAM user and a certificate valid for the connection host:

```sh
REDDB_PG_AUTH_METHOD=scram-sha-256 red server --vault --require-auth --path ./local.rdb \
  --pg-bind 127.0.0.1:5432 \
  --wire-tls-cert server.crt --wire-tls-key server.key
psql 'postgres://alice@localhost:5432/reddb?sslmode=verify-full&sslrootcert=root.crt&channel_binding=require'
```

Supply the password through libpq's prompt or password file. An incorrect
password returns SQLSTATE `28P01`. Each authenticated session has the RedDB
user, role and tenant of that principal. A user that belongs to a tenant has to
send `tenant` as a startup parameter next to `user`. `psql` and other clients
built on `libpq` can't do that. If that user is deleted, disabled or changed,
the connection ends with SQLSTATE `57P01`; see
[Open connections](../security/tokens.md#open-connections).

- **With no auth store configured**, the listener falls back to *trust* auth
  **for loopback binds only** (`127.0.0.1` / `::1` / `localhost`): any local
  client connects without a password under the ambient embedded identity. A
  startup warning is logged whenever this fallback is active. A non-loopback
  bind with no credentials configured refuses every connection with `28P01`;
  it never grants unauthenticated access off loopback.

## Safe Parameter Binding Status

The PG listener supports PostgreSQL's extended protocol (`Parse` / `Bind` /
`Describe` / `Execute`) for `$N` placeholders. PostgreSQL drivers that send
prepared/parameterized statements can bind numeric, text, bool, bytea, JSON,
UUID, timestamp, and RedDB vector parameters without string concatenation. The
cross-driver binding contract is tracked in
[ADR #352](https://github.com/reddb-io/reddb/issues/352).

`ASK` also accepts a bound question over the extended protocol:

```sql
ASK $1::text STRICT OFF LIMIT 5
```

The PG listener returns `ASK` as a normal non-streaming, single-row result set.
Streaming `ASK ... STREAM` is available through HTTP/SSE, not PG-wire. The
`sources_flat` / `citations` / `validation` contract is
[ADR 0013](../../../.red/adr/0013-ask-grounding-citations.md), created from
[#392](https://github.com/reddb-io/reddb/issues/392).

## From a driver

The examples below use normal driver APIs. Static SQL may use the simple-query
path; parameterized calls use the extended protocol.

### Rust (`tokio-postgres` / `sqlx`)

```rust
let (client, conn) = tokio_postgres::connect(
    "host=localhost port=5432 user=reddb",
    tokio_postgres::NoTls,
).await?;
tokio::spawn(async move { conn.await.unwrap() });

let rows = client
    .query("SELECT id, email FROM users WHERE id = $1", &[&42i32])
    .await?;
```

### Go (`pgx`)

```go
conn, err := pgx.Connect(ctx, "postgres://reddb@localhost:5432/reddb")
rows, err := conn.Query(ctx, "SELECT id, email FROM users WHERE id = $1", 42)
ask, err := conn.Query(ctx, "ASK $1::text STRICT OFF LIMIT 5", "why did login fail?")
```

### Python (`psycopg`)

```python
import psycopg
with psycopg.connect("host=localhost port=5432 user=reddb") as conn:
    with conn.cursor() as cur:
        cur.execute("SELECT id, email FROM users WHERE id = %s", (42,))
        for row in cur.fetchall():
            print(row)
        cur.execute("ASK %s::text STRICT OFF LIMIT 5", ("why did login fail?",), prepare=True)
        print(cur.fetchone())
```

### Java (JDBC)

```java
try (PreparedStatement ps = conn.prepareStatement(
        "ASK ?::text STRICT OFF LIMIT 5")) {
    ps.setString(1, "why did login fail?");
    try (ResultSet rs = ps.executeQuery()) {
        if (rs.next()) {
            System.out.println(rs.getString("answer"));
        }
    }
}
```

## ASK Result Columns

`ASK` over PG-wire always returns one row with the canonical non-streaming ASK
shape:

| Column | PG type/OID | Notes |
|--------|-------------|-------|
| `answer` | text / 25 | Synthesised answer text |
| `cache_hit` | bool / 16 | Whether answer cache supplied the row |
| `citations` | jsonb / 3802 | Citation marker metadata |
| `completion_tokens` | int8 / 20 | Completion token count |
| `cost_usd` | numeric / 1700 | Estimated provider cost |
| `mode` | text / 25 | `strict` or `lenient` |
| `model` | text / 25 | Provider model that answered |
| `prompt_tokens` | int8 / 20 | Prompt token count |
| `provider` | text / 25 | Provider that answered |
| `retry_count` | int8 / 20 | Citation-validation retries |
| `sources_flat` | jsonb / 3802 | Flat source array used by `[^N]` markers |
| `validation` | jsonb / 3802 | Validation result, warnings, and errors |

## Protocol coverage

| Feature | Status |
|---------|--------|
| Startup message + parameter negotiation | ✅ |
| Simple query (`Q` frame) | ✅ |
| RowDescription (`T`) / DataRow (`D`) / CommandComplete (`C`) | ✅ |
| ReadyForQuery (`Z`) | ✅ |
| ErrorResponse (`E`) | ✅ |
| Cleartext password auth | ✅ |
| TLS negotiation | SSLRequest and direct TLS with ALPN `postgresql` |
| Extended query (Parse / Bind / Describe / Execute / Close / Sync) | ✅ |
| Prepared statements and portals | ✅ |
| ParameterDescription (`t`) on Describe-statement | ✅ |
| Row-limited Execute + PortalSuspended (`s`) | ✅ |
| SCRAM-SHA-256 / SCRAM-SHA-256-PLUS | Available when SCRAM is enabled |
| CancelRequest | Protocol 3.0 and 3.2 backend keys, cancellation at engine checkpoints |
| GSSAPI encryption | 🟡 Out of scope |
| COPY protocol | Table synchronization supports text COPY OUT. Logical streaming uses COPY BOTH. |
| LISTEN / NOTIFY | PG asynchronous notification delivery is unimplemented |
| Logical replication | Persistent logical slots, initial table copy and committed `pgoutput` changes on a RedDB primary |

### Codes of a broken rule

| Code | The write breaks |
|---|---|
| `23502` | `NOT NULL`: a value is missing. Also when `ALTER TABLE` makes a column `NOT NULL` and a row has no value in it |
| `23505` | `PRIMARY KEY`, `UNIQUE` or a unique index: the value is there already |
| `23514` | `CHECK` |

## Type mapping

RedDB values are returned in PG text format under the following OIDs:

| RedDB type | PG OID | Notes |
|------------|--------|-------|
| Integer / UnsignedInteger | 20 (int8) | 64-bit |
| Float | 701 (float8) | 64-bit |
| Boolean | 16 (bool) | `t` / `f` |
| Text | 25 (text) | UTF-8 |
| Json / Blob | 114 (json) / 17 (bytea) | |
| TimestampMs | 1184 (timestamptz) | ms → ISO-8601 |
| Date | 1082 (date) | Unix days → YYYY-MM-DD |
| Vector | 38000 (reddb vector) | RedDB-reserved stable OID |
| NodeRef / EdgeRef | 25 (text) | Serialised string |
| Null | — | NULL bytes |

Inbound bind parameters accept the following PostgreSQL OIDs:

| PG OID | RedDB Value |
|--------|-------------|
| 16 (`bool`) | Boolean |
| 17 (`bytea`) | Blob |
| 20/21/23/26 (`int8`/`int2`/`int4`/`oid`) | Integer |
| 700/701/1700 (`float4`/`float8`/`numeric`) | Float |
| 25/1043/705 (`text`/`varchar`/`unknown`) | Text |
| 114/3802 (`json`/`jsonb`) | Json |
| 1114/1184 (`timestamp`/`timestamptz`) | Timestamp |
| 2950 (`uuid`) | Uuid |
| 38000 (`reddb vector`) | Vector |

Vector OID `38000` is RedDB-reserved. PostgreSQL extension OIDs are normally
cluster-local, so RedDB does not claim pgvector's dynamic catalog OID. Text
binds use JSON vector literals such as `[1.0, 0.0]`; binary binds use the
pgvector-compatible shape `i16 dimensions`, `i16 reserved`, then big-endian
`f32` values.

## Catalog compatibility

PG-wire translates a focused PostgreSQL catalog slice from RedDB's `red.*`
virtual schema so generic clients can inspect tables, columns, and indexes
without RedDB-specific metadata calls.

Supported read-only views:

| PostgreSQL relation | RedDB source |
|---------------------|--------------|
| `information_schema.tables` | `red.collections` |
| `information_schema.columns` | `red.columns` |
| `pg_catalog.pg_tables` | `red.collections` |
| `pg_catalog.pg_indexes` | `red.indices` |
| `pg_catalog.pg_namespace` | synthetic `red` namespace |
| `pg_catalog.pg_class` | `red.collections` + `red.indices` |
| `pg_catalog.pg_attribute` | `red.columns` |

The translator handles simple equality filters on table/schema/column names and
`COUNT(*)` probes. It is intentionally read-only and only runs for `SELECT` or
`WITH` queries that reference the supported catalog relations.

Every logged-in user can read these views, without a right on `red.*`. They
list only the tables, columns and indexes that the user may read.

## Session state

> [!WARNING]
> **`SET LOCAL TENANT 'acme'` has no effect over the PostgreSQL port.** The server answers
> `SET`, but the following statements run **without** a tenant. Put `WITHIN TENANT 'acme'`
> in front of each statement, or use a
> [login with its own tenant](../security/multi-tenancy.md#users-of-a-tenant).

Every PG-wire connection gets its own thread context, so session-local
state isolated per connection:

- `BEGIN` / `COMMIT` / `ROLLBACK` are per-connection
- `SET TENANT 'acme'` has no effect on later statements yet, although the server
  accepts it. Log in as a
  [user of the tenant](../security/multi-tenancy.md#users-of-a-tenant) instead
- `SAVEPOINT` stacks are per-connection

## Event workflow primitives

RedDB's event-workflow primitives — live queue wait, delayed queue messages,
queue retry policy, ephemeral notifications, and durable streams — all reach
through PG-wire. The wire surfaces are split deliberately:
[ADR 0028](../../../.red/adr/0028-live-queue-notification-stream-boundaries.md)
keeps queue delivery state separate from ephemeral pub/sub, and PG-wire
honours that split. See [Event Workflow](../data-models/event-workflow.md)
for the full transport matrix and the Honker migration boundary.

### `QUEUE READ ... WAIT <duration>`

The RedDB queue primitive — including `QUEUE PUSH`, `QUEUE READ`, `QUEUE ACK`,
`QUEUE NACK`, delayed messages, and `RETRY_DELAY` — works over PG-wire with
the same semantic result shape as HTTP, RedWire, and gRPC. The live wait form
is autocommit-only and rejected inside an explicit `BEGIN` / `COMMIT`
transaction:

```sql
-- Block up to 30 s waiting for a job
QUEUE READ jobs GROUP workers CONSUMER w1 COUNT 1 WAIT 30s
-- Returns the job rows on wake, or zero rows on timeout.
```

A wait that exceeds the server's `queue.max_wait_ms` cap in `red.config` is
rejected immediately. Shutdown or connection cancellation returns an
explicit cancellation error, not an empty result. See
[Queue configuration](../data-models/queues.md#configuration) for the cap and
[Queue telemetry](../data-models/queues.md#telemetry--metrics) for the wait
counters.

### Notifications

The [native notification registry](../data-models/notifications.md) supports
ephemeral subscriptions. The PG listener does not deliver `NotificationResponse`
frames to PostgreSQL clients.

## `EXPLAIN ANALYZE` DML Never Commits

RedDB deliberately diverges from PostgreSQL for mutating `EXPLAIN ANALYZE`.
PostgreSQL executes and commits DML under `EXPLAIN ANALYZE`; RedDB executes the
statement inside a snapshot-isolation transaction that always aborts. The result
reports real counters such as `actual_rows` and `actual_ms`, but no INSERT,
UPDATE, DELETE, subscription event, queue message, or trigger effect is
committed.

Use `EXPLAIN <dml>` for the cheap plan-only tier and `EXPLAIN ANALYZE <dml>` for
paid truth counts. In both cases, the invariant is the same: RedDB never commits
under `EXPLAIN`.

## Limitations

- Binary format output is not yet emitted — everything returns in
  text format.
- Protocol negotiation and client authentication are tested with libpq from
  PostgreSQL 17, 18 and 19. Versions 18 and 19 also exercise protocol 3.2.
- Row filters, column lists, binary logical tuples and two-phase decoding are outside the supported publication options.

## Publish a table to PostgreSQL

Start a persistent RedDB primary. Use an unscoped identity with the
`cluster:replication:stream` permission. Create the same table and primary key
in both databases before starting its subscription.

```sql
CREATE TABLE wire_items (
    tenant_id TEXT, id INTEGER, label TEXT,
    PRIMARY KEY (tenant_id, id)
);
```

On RedDB, run `CREATE PUBLICATION wire_pub FOR TABLE wire_items`. On the
PostgreSQL subscriber, replace the host, role and passfile path below.
The subscriber's operating-system account must be able to read the passfile.

```sql
CREATE SUBSCRIPTION wire_sub
    CONNECTION 'host=<publisher> port=<pg-port> dbname=reddb user=<role> passfile=<path>'
    PUBLICATION wire_pub;
```

The subscription copies initial rows and then receives committed inserts,
updates and deletes. RedDB stores the previous primary key in native logical
updates and deletes for published tables. A durable slot retains the
unconfirmed WAL position while its subscriber is disconnected. The
`replication=database` connection also accepts `IDENTIFY_SYSTEM`.

The [subscriber test](../../../tests/pgwire_clients/logical_subscription.sh)
exercises initial synchronization, composite key changes, aborts, savepoints,
deletion, filtering and reconnect. It passed against PostgreSQL 17.12, 18.7
and 19.0. [Real-client matrix](https://github.com/reddb-io/reddb/actions/runs/47604904319)

## See also

- [gRPC API](grpc.md)
- [HTTP API](http.md)
- [Auth Overview](../security/overview.md)
- [Transactions](../query/transactions.md)
