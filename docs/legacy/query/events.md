# Event Subscriptions

`WITH EVENTS` declares collection-to-queue event subscriptions. The canonical
data-model guide is [Events](../data-models/events.md); this page is the compact
SQL/RQL syntax reference.

```sql
CREATE TABLE users (id INT, email TEXT) WITH EVENTS;
```

When `TO` is omitted, RedDB creates `<table>_events` as a fanout queue.

```sql
CREATE TABLE users (id INT, email TEXT) WITH EVENTS TO audit_log;
CREATE TABLE users (id INT, email TEXT) WITH EVENTS (INSERT, UPDATE);
CREATE TABLE users (id INT, email TEXT) WITH EVENTS REDACT (email);
CREATE TABLE users (id INT, email TEXT, status TEXT) WITH EVENTS WHERE status = 'active';
```

Subscriptions can be changed with `ALTER TABLE`:

```sql
ALTER TABLE users ENABLE EVENTS TO audit_log;
ALTER TABLE users DISABLE EVENTS;
```

The clauses `TO`, `REDACT` and `WHERE` may come in any order. `WHERE` follows the
rules of `WHERE` in a query. It can't have a subquery or a parameter; such a
statement is refused.

Existing rows are not emitted automatically when a subscription is created.
Use `EVENTS BACKFILL` to enqueue synthetic bootstrap events for a subscription
target:

```sql
EVENTS BACKFILL users TO audit_log;
EVENTS BACKFILL users WHERE status = 'active' TO audit_log LIMIT 1000;
```

> [!WARNING]
> **`EVENTS BACKFILL` can miss rows.** It only finds rows that are still in memory,
> so after a restart or a checkpoint it can send nothing, without an error.
> Compare `matched` in its answer with `SELECT COUNT(*)`. For missing rows, read
> them with `SELECT` and send them with `QUEUE PUSH`.

Backfill events carry `synthetic: true`, use deterministic event ids so reruns
do not duplicate queue messages, respect the target subscription's `REDACT`
clause, and follow the active tenant scope. `EVENTS BACKFILL STATUS <collection>`
is reserved for the status slice and currently returns an explicit
not-implemented error.

Event payloads identify changed items with the public item envelope vocabulary:
`rid` is the RedDB ID, `collection` is the source collection, and `kind` is the
item kind such as `row`, `document`, `kv`, `node`, or `edge`.

Inspect subscriptions with `EVENTS STATUS`:

```sql
EVENTS STATUS;
EVENTS STATUS users;
SELECT * FROM red.subscriptions;
```

Queues cannot subscribe to events themselves:

```sql
CREATE QUEUE audit_log WITH EVENTS;
```

That statement is rejected with `queues cannot have event subscriptions`. RedDB also rejects subscription graphs that would create a cycle.
