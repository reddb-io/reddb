# Expiry and Retention

This page shows which settings delete old data, and how the `TTL` of a hypertable works.

> [!IMPORTANT]
> **Older versions deleted nothing by the `TTL` of a hypertable.** After an upgrade, such a
> hypertable keeps its rows until you [confirm the `TTL`](#confirm-the-ttl-after-an-upgrade).

## What deletes old data

| Setting | Works for | Deletes rows? |
|---|---|---|
| `INSERT … WITH TTL`, `WITH EXPIRES AT` | Tables, documents | Yes, in the background |
| `CREATE TABLE … WITH TTL` | Tables | Yes, in the background |
| `ALTER TABLE … SET RETENTION … ON column` | Tables | Yes, by the time in that column |
| `ALTER COLLECTION … SET RETENTION` | Streams | Yes, by `created_at` |
| `CREATE TIMESERIES … RETENTION` | Time series | Yes, counted from the **insertion** of the row |
| `ALTER COLLECTION … SET RETENTION` | Time series | Yes, but only rows inserted after the statement |
| `POST /logs/{name}/retention` with a body | Log collections | Yes, once per call. See [Log Collections](../guides/log-collections.md#post-logsnameretention) |
| `CREATE METRICS … RETENTION` | Metrics | Only when you call `POST /retention/apply`, by the time of the sample |
| `CREATE HYPERTABLE … RETENTION` | Hypertables | Yes, counted from the **insertion** of the row |
| `CREATE HYPERTABLE … TTL`, `HYPERTABLE_SET_TTL` | Hypertables | Yes, whole chunks, by the **time column** |
| `HYPERTABLE_DROP_CHUNKS_BEFORE`, `HYPERTABLE_SWEEP_EXPIRED` | Hypertables | Yes, once per call, whole chunks, by the time column |

`Table(Ledger)` collections refuse a TTL, because deleting a row would break the hash
chain.

To keep all rows, leave `RETENTION` out. `RETENTION 0` means the same, and a negative
value is refused. **In v1.62.24 and earlier, never use either of them:** every new row
disappears at once, without an error.

A deleted row no longer appears in queries. That isn't proof that its values are gone
from the database files, the write-ahead log or backups.

## See which retention is active

```sql
SELECT name, retention_duration, retention_status FROM red.retention
WHERE retention_status IS NOT NULL;
```

`retention_duration` is in milliseconds. With the status `active`, the server deletes by
this retention. With `stored`, the setting exists, but the server deletes nothing by
itself: that is so for a `TTL` that [needs your confirmation](#confirm-the-ttl-after-an-upgrade), for metrics, and for a time series whose
`SET RETENTION` comes from v1.62.24 or earlier.

## Delete old rows from a hypertable

**To keep the last 90 days by the time column,** set a `TTL`:

```sql
CREATE HYPERTABLE access_log TIME_COLUMN ts CHUNK_INTERVAL '1d' TTL '90d';
```

For a hypertable that exists already:

```sql
SELECT HYPERTABLE_SET_TTL('access_log', '90d');
```

`HYPERTABLE_SET_TTL('access_log', NULL)` removes the `TTL`.

A chunk expires as a whole, 90 days after its last row. With a chunk interval of one day, a
row can therefore stay up to one day longer. The server deletes the rows of expired chunks
in the background, in small batches. Until then, every query still returns them. A row that
arrives late, with a time in an expired chunk, is deleted too.

**To delete old chunks once,** give the time in Unix nanoseconds:

```sql
SELECT HYPERTABLE_DROP_CHUNKS_BEFORE('access_log', 1714000000000000000);
```

It returns the number of chunks whose last row is not after this time. The background
deletes their rows, also after a restart. Rows that you insert after the statement stay.

`HYPERTABLE_SWEEP_EXPIRED('access_log')` does the same for the chunks past the `TTL`, and
`HYPERTABLE_SWEEP_ALL_EXPIRED()` for all hypertables. You rarely need them, because the
server looks for expired chunks by itself. Both take the current time as an optional last
argument and refuse a time in the future.

These functions need the rights to alter the table and to delete its rows.

**To count from the insertion instead,** use `RETENTION`:

```sql
CREATE HYPERTABLE access_log TIME_COLUMN ts CHUNK_INTERVAL '1d' RETENTION 90 d;
```

It deletes each row 90 days after its insertion. If you import old data, it stays for the
full period after the import.

## Confirm the TTL after an upgrade

A `TTL` that an older version stored deletes nothing, so that no rows disappear by surprise.
The server writes a warning to its log at each start, and `red.retention` shows the status
`stored` with an estimate of the expired rows:

```sql
SELECT name, retention_duration, expired_row_count_estimate FROM red.retention
WHERE retention_status = 'stored';
```

Set the `TTL` again to confirm it. **From then on, the server deletes the expired rows, and
only a backup brings them back:**

```sql
SELECT HYPERTABLE_SET_TTL('access_log', '90d');
```

If your application calls `HYPERTABLE_SET_TTL` at every start, it confirms the `TTL` without
asking. Check the value before the upgrade.

Chunks that you dropped on an older version kept their rows. These rows appear in all
queries again. Call `HYPERTABLE_DROP_CHUNKS_BEFORE` once more to delete them.

## Time series

```sql
CREATE TIMESERIES sensor_data RETENTION 365 d;
```

The period counts from the insertion of the row, not from its `timestamp`. If you import
old data, it stays for the full period after the import.

To set or change the period later:

```sql
ALTER COLLECTION sensor_data SET RETENTION 90 d;
ALTER COLLECTION sensor_data UNSET RETENTION;
```

Both statements count for rows inserted from then on. Rows that are already stored keep
the lifetime they got when they were inserted. The answer of `SET RETENTION` contains the
statements that delete the older ones. If you ran `SET RETENTION` on v1.62.24 or earlier,
it deletes nothing. Run it again.

## See also

- [Tables: retention by a column](./tables.md#retention-by-a-table-column)
- [Hypertables](./hypertables.md)
- [Time-Series](./timeseries.md)
- [Metrics](./metrics.md)
- [Known Issues](../reference/limitations.md#known-issues)
