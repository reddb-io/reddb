# Transactions & MVCC

RedDB implements PostgreSQL-style transaction control with snapshot
isolation. Every connection can open a transaction, nest savepoints,
and roll back to any level without affecting other connections.

The v1 table-row guarantee is the MVCC history-store contract from
[ADR 0014](../../../.red/adr/0014-mvcc-history-store-and-transaction-recovery.md)
and [PRD #432](https://github.com/reddb-io/reddb/issues/432): SQL
table rows use stable logical identity, versioned `UPDATE`, tombstone
`DELETE`, first-committer-wins conflict checks, atomic `TxCommitBatch`
recovery, and later removal of obsolete history.

Non-table models keep their existing documented transaction behavior
until each path adopts the same history-store resolver. Some paths
already route reads through the shared `xmin` / `xmax` visibility
resolver, so they participate in single-node transaction visibility,
but RedDB does not claim versioned `UPDATE`, historical index fallback,
or old-snapshot history-store reads for every model yet.

```sql
BEGIN;
INSERT INTO orders (id, total) VALUES (1, 100);
INSERT INTO social NODE (label, name) VALUES ('User', 'alice');
INSERT VECTOR INTO embeddings (id, dense) VALUES (1, [...]);
QUEUE PUSH fulfillment {order_id: 1};
COMMIT;
-- table-row MVCC uses the history-store contract; non-table model
-- behavior is limited to the documented path for that model
```

## Quick reference

| Statement | Effect |
|-----------|--------|
| `BEGIN` / `START TRANSACTION` | Open a transaction; allocate `xid` |
| `COMMIT` | Publish the transaction's staged writes |
| `ROLLBACK` | Discard staged writes |
| `SAVEPOINT name` | Push a sub-transaction level |
| `RELEASE SAVEPOINT name` | Pop savepoint (work survives) |
| `ROLLBACK TO SAVEPOINT name` | Abort sub-xids above the savepoint |
| `VACUUM [table]` | Reclaim obsolete table-row history and tombstones not pinned by active snapshots |

## Basic usage

```sql
BEGIN;
INSERT INTO users (id, email) VALUES (1, 'a@b');
UPDATE users SET email = 'x@y' WHERE id = 1;
COMMIT;
```

If the application crashes or the connection drops before `COMMIT`,
in-flight transaction state is discarded because the WAL never sees a
complete commit record.

**Keep transactions short, and end each one with `COMMIT` or `ROLLBACK`.** While a
transaction is open, even an idle or read-only one, queries on other connections can't
use indexes and read the whole table. The results stay right.
[See the measured times](./make-queries-fast.md#keep-transactions-short).

**Inside `BEGIN ... COMMIT`, queries don't use indexes either.** Every `SELECT` and every
`UPDATE` with a `WHERE` reads the whole table. Run single statements without `BEGIN`, and use a
transaction only where several changes belong together. Check whether your framework or ORM opens
a transaction for every request.

## Commit-time observable effects

Observable effects fire only at `COMMIT`. Subscription event delivery,
queue message visibility, and queue-wait notifications are not published
while a transaction is executing. If the transaction aborts, those effects
are discarded with the staged writes and must not be observable on any
channel.

This is an engine contract, not a best-effort behavior. It is required by
[ADR 0071](../../../.red/adr/0071-explain-never-commits.md), where
`EXPLAIN ANALYZE` for mutating statements executes inside a transaction
that always aborts.

## Canonical reservation recipe

Use a transaction when a workflow must claim resource units, remember an
application-defined idempotency key, and enqueue downstream work as one
logical outcome. The application owns the reservation schema; RedDB supplies
the transaction boundary, `UPDATE ... CLAIM`, primary-key enforcement for the
idempotency key, and durable queue write.

```sql
CREATE TABLE inventory_units (
  sku TEXT,
  unit_id INT PRIMARY KEY,
  status TEXT,
  reservation_key TEXT
);

-- A concurrent CLAIM must order candidates through a compatible index
-- (ADR 0063). The reservation below claims `ORDER BY unit_id`, so index it.
CREATE INDEX idx_inventory_units_unit_id ON inventory_units (unit_id);

CREATE TABLE reservation_idempotency (
  idempotency_key TEXT PRIMARY KEY,
  reservation_id TEXT,
  units_claimed INT
);

CREATE QUEUE reservation_work;
```

On every request, first look up the caller's idempotency key. If a row already
exists, return that stored outcome instead of running the claim again:

```sql
SELECT reservation_id, units_claimed
FROM reservation_idempotency
WHERE idempotency_key = 'reserve-1';
```

If no outcome exists, claim the units, store the idempotency key, and enqueue
the follow-up work before `COMMIT`:

```sql
BEGIN;

UPDATE inventory_units
SET status = 'claimed', reservation_key = 'reserve-1'
WHERE sku = 'sku-1' AND status = 'available'
CLAIM EXACT 2 ORDER BY unit_id ASC
RETURNING unit_id;

INSERT INTO reservation_idempotency
  (idempotency_key, reservation_id, units_claimed)
VALUES
  ('reserve-1', 'resv-reserve-1', 2);

QUEUE PUSH reservation_work
  {kind: 'reservation_claimed', reservation_id: 'resv-reserve-1'};

COMMIT;
```

`CLAIM EXACT` makes a short reservation fail without committing a partial
claim. If any step fails, issue `ROLLBACK`; the claimed resource rows,
idempotency outcome, and queued work are discarded together. After `COMMIT`,
a retry of `reserve-1` reads `reservation_idempotency` and observes the
existing outcome, so it does not claim more units or enqueue duplicate work.

## Isolation

Each `BEGIN` captures a snapshot — a frozen view of the database that
excludes every transaction still in flight at the moment of capture.
All reads inside the transaction see that snapshot:

```sql
-- session A
BEGIN;
SELECT count(*) FROM users;   -- 100

-- session B  (concurrent)
INSERT INTO users ...;         -- adds row
COMMIT;

-- back in session A
SELECT count(*) FROM users;   -- still 100 — B's row is invisible
COMMIT;

SELECT count(*) FROM users;   -- 101 — autocommit sees latest
```

Own writes are always visible inside the writing transaction even when
the sub-xid exceeds the captured snapshot (needed so the writer can
observe its own savepoint work).

RedDB uses snapshot isolation with first-committer-wins conflict
detection for table rows. If two concurrent transactions update or
delete the same logical row, the first transaction to commit wins; the
later conflicting commit fails with a serialization conflict instead
of silently overwriting the committed version.

## Savepoints

`SAVEPOINT` opens a nested sub-transaction. Writes inside the
savepoint are stamped with a dedicated sub-xid so they can be rolled
back independently of the parent.

```sql
BEGIN;
INSERT INTO users (id, email) VALUES (1, 'a@b');

SAVEPOINT try_risky;
UPDATE users SET email = NULL WHERE id = 1;
-- oops, violates downstream invariant
ROLLBACK TO SAVEPOINT try_risky;
-- row 1 has email = 'a@b' again

INSERT INTO users (id, email) VALUES (2, 'c@d');
COMMIT;
-- final state: two rows, email columns untouched by the bad UPDATE
```

`RELEASE SAVEPOINT name` pops the savepoint but promotes its writes
into the enclosing scope — equivalent to "the sub-work succeeded, merge
it up".

## MVCC tombstones

For SQL table rows, `DELETE` writes a tombstone version for the row's
logical identity instead of physically removing the row immediately:

1. The pre-delete row version is retained in the history store.
2. The current store records a tombstone for the same `logical_id`.
3. Other active snapshots can still resolve the historical version.
4. `VACUUM` later reclaims the tombstone and historical version only
   after no active transaction, snapshot, VCS pin, or retention horizon
   can still need them.

> [!WARNING]
> **For now, run queue commands outside a transaction.** On a server that isn't a primary,
> `ROLLBACK` doesn't bring back messages that were stored before the last checkpoint or
> restart: they are lost. See the [known issue](../reference/limitations.md#known-issues).

Queue `ACK` (via `QUEUE POP`) inside a transaction keeps its existing
tombstone-based transaction behavior: the message is not made
permanently unavailable until the transaction commits. That is not the
same as the table-row history-store guarantee.

```sql
BEGIN;
QUEUE POP jobs;               -- tombstones the message for this session
-- business logic fails
ROLLBACK;
-- message is visible again for the next consumer
```

Autocommit table-row `DELETE` uses the same tombstone/history path as
explicit transactions. A standalone server removes these rows by itself later;
see the notes about automatic clean-up below.

## Commit recovery boundary

Committed table-row transactions are durable at the `TxCommitBatch`
boundary. Recovery applies only complete, valid commit batches; an
incomplete batch or in-flight transaction is discarded after restart.
Complete committed batches are replayed idempotently.

The commit path preserves WAL-before-data ordering: RedDB validates
conflicts, builds and appends the `TxCommitBatch`, makes the batch
durable according to the configured WAL policy, applies current-store,
history-store, and index changes, then acknowledges success.

## Versioned UPDATE

For SQL table rows, `UPDATE` creates a new physical version for the
same logical row. The previous committed version is retained as
history and remains visible to snapshots that started before the
update committed.

```sql
-- session A
BEGIN;
SELECT status FROM orders WHERE id = 1; -- 'pending'

-- session B
UPDATE orders SET status = 'paid' WHERE id = 1;

-- back in session A: old snapshot still resolves the prior version
SELECT status FROM orders WHERE id = 1; -- 'pending'
COMMIT;

SELECT status FROM orders WHERE id = 1; -- 'paid'
```

## Visibility rules

A tuple is visible to a reader when all of these hold:

- `xmin == 0` **or** the writer's xid committed before the reader's
  snapshot **and** isn't in the snapshot's in-progress set
- `xmax == 0` **or** the deleter aborted **or** the deleter committed
  after the reader's snapshot

The reader's snapshot records the exact set of in-progress xids at
capture time, so a `BEGIN` in connection A does not leak its writes
into an already-open transaction in connection B until A commits.

## Observability

Every `BEGIN` / `COMMIT` / `ROLLBACK` / savepoint action returns a
status string including the `xid` allocated — useful for correlating
transactions across logs:

```
BEGIN — xid=427 (snapshot isolation)
SAVEPOINT step_1 — sub_xid=428
ROLLBACK TO SAVEPOINT step_1 — aborted 1 sub_xid(s), revived 0 tombstone(s)
COMMIT — xid=427 committed
```

## Isolation levels

`BEGIN` / `START TRANSACTION` accepts an optional `ISOLATION LEVEL`
clause. Weaker PG-compatible modes use the snapshot engine; `SERIALIZABLE`
adds SSI rw-antidependency checks for SQL table rows:

| Requested level       | Actual semantics                 |
|-----------------------|----------------------------------|
| `READ UNCOMMITTED`    | Snapshot (upgraded — we never expose dirty rows) |
| `READ COMMITTED`      | Snapshot                         |
| `REPEATABLE READ`     | Snapshot (PG maps RR→snapshot too) |
| `SNAPSHOT`            | Snapshot                         |
| _(omitted)_           | Snapshot (default)               |
| `SERIALIZABLE`        | Serializable Snapshot Isolation for table rows |

Serializable transactions record visible SQL table-row reads by stable
logical row id. When a concurrent serializable transaction writes a newer
version of the same logical row, RedDB records the rw-antidependency edge.
At commit, a transaction that would complete a dangerous structure of two
consecutive rw-antidependency edges aborts with the existing retryable
`serialization conflict` error class.

SSI state is retained while overlapping transactions can still need it:
read sets and rw edges are dropped when transactions commit or roll back
and the active serializable overlap drains. This follows the same retention
boundary as the oldest-active MVCC machinery; a long-running serializable
transaction can therefore retain concurrent committed SSI metadata until it
finishes.

## Limitations

- The history-store MVCC guarantee applies to SQL table rows first.
  Full multi-model rollout is out of scope for this slice; non-table
  models either use the shared resolver where implemented or retain
  their existing documented behavior.
- Serializable isolation currently covers SQL table rows. Predicate ranges,
  phantom protection beyond materialized logical-row reads, and full
  multi-model SSI are out of scope.
- Manual `VACUUM` is supported for table-row history and tombstone GC.
  Standalone runtimes using the embedded deployment profile also reclaim
  obsolete table-row versions in bounded background batches, respecting
  active snapshots. Replicated profiles require a distributed retention
  boundary and do not run this automatic collector. See
  [maintenance qualification](../testing/storage-growth-regressions.md#maintenance-cost-under-sustained-load).
- Current secondary indexes plus MVCC recheck/fallback provide the
  table-row correctness target. Historical secondary indexes are out
  of scope.
- Prepared transactions, two-phase commit, distributed transaction
  consensus, and cross-node transaction atomicity are out of scope.
- The commit recovery boundary is the complete `TxCommitBatch`.
  In-flight transactions that do not reach that boundary before crash
  are discarded on recovery. Complete committed batches are replayed
  idempotently.

## See also

- [ADR 0014 — MVCC history store and transaction crash recovery](../../../.red/adr/0014-mvcc-history-store-and-transaction-recovery.md)
- [PRD #432 — MVCC history store and transaction crash recovery](https://github.com/reddb-io/reddb/issues/432)
- [Row Level Security](../security/rls.md)
- [Multi-Tenancy](../security/multi-tenancy.md)
- [WAL & Recovery](../engine/wal.md)
