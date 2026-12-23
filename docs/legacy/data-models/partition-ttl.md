# Expiry and Retention

This page shows which settings delete old data, and what to do for hypertables,
where the `TTL` deletes nothing.

> [!WARNING]
> **The `TTL` of a hypertable doesn't delete rows.** All rows stay stored, and
> `COUNT(*)`, `SUM` and a `SELECT` without a filter still include them. Use `RETENTION`
> for a new hypertable, and `DELETE` for an existing one. See
> [Delete old rows from a hypertable](#delete-old-rows-from-a-hypertable).

## What deletes old data

| Setting | Works for | Deletes rows? |
|---|---|---|
| `INSERT … WITH TTL`, `WITH EXPIRES AT` | Tables, documents | Yes, in the background |
| `CREATE TABLE … WITH TTL` | Tables | Yes, in the background |
| `ALTER TABLE … SET RETENTION … ON column` | Tables | Yes, by the time in that column |
| `ALTER COLLECTION … SET RETENTION` | Streams | Yes, by `created_at` |
| `CREATE TIMESERIES … RETENTION` | Time series | Yes, counted from the **insertion** of the row |
| `CREATE METRICS … RETENTION` | Metrics | Only when you call `POST /retention/apply`, by the time of the sample |
| `CREATE HYPERTABLE … RETENTION` | Hypertables | Yes, counted from the **insertion** of the row |
| `CREATE HYPERTABLE … TTL` | Hypertables | **No** |
| `HYPERTABLE_SET_TTL`, `HYPERTABLE_SWEEP_EXPIRED`, `HYPERTABLE_DROP_CHUNKS_BEFORE` | Hypertables | **No** |

`Table(Ledger)` collections refuse a TTL, because deleting a row would break the hash
chain.

**Never use `RETENTION 0` or a negative value** in `CREATE TIMESERIES` or
`CREATE HYPERTABLE`: every new row disappears at once, without an error. To keep all rows,
leave `RETENTION` out.

A deleted row no longer appears in queries. That isn't proof that its values are gone
from the database files, the write-ahead log or backups.

## Delete old rows from a hypertable

**For a new hypertable,** set `RETENTION` when you create it:

```sql
CREATE HYPERTABLE access_log TIME_COLUMN ts CHUNK_INTERVAL '1d' RETENTION 90 d;
```

It deletes each row 90 days after its insertion, not by its time column. If you import old
data, it stays for the full period after the import.

**In an existing hypertable,** delete the rows yourself. A hypertable is append-only, so it
refuses `DELETE`. Turn that off, delete, and turn it on again:

```sql
ALTER TABLE access_log SET APPEND_ONLY = false;
DELETE FROM access_log WHERE ts < 1714000000000000000;
ALTER TABLE access_log SET APPEND_ONLY = true;
```

`ts` is the time column, in Unix nanoseconds. Between the first and the last statement,
other users with the rights for it can change and delete rows too. Run the three
statements from a scheduled job if you want to keep only the last days.

## What a TTL on a hypertable does

```sql
CREATE HYPERTABLE access_log TIME_COLUMN ts CHUNK_INTERVAL '1d' TTL '90d';
```

The server removes expired chunks from its list of chunks, but not the rows in them.
`HYPERTABLE_SHOW_CHUNKS` no longer shows such a chunk. The answers then differ:

- `COUNT(*)` and `SUM` include the rows, with and without a filter on the time column.
- `SELECT` without a filter on the time column returns the rows.
- `SELECT` with a filter on the time column can leave them out.

Leave the `TTL` out if you need the same answer from each of these queries.
`HYPERTABLE_SET_TTL` and `HYPERTABLE_DROP_CHUNKS_BEFORE` have the same effect.

## Time series

```sql
CREATE TIMESERIES sensor_data RETENTION 365 d;
```

The period counts from the insertion of the row, not from its `timestamp`. If you import
old data, it stays for the full period after the import.

Set `RETENTION` when you create the time series. `ALTER COLLECTION … SET RETENTION` is
accepted for a time series, but deletes nothing there.

## See also

- [Tables: retention by a column](./tables.md#retention-by-a-table-column)
- [Hypertables](./hypertables.md)
- [Time-Series](./timeseries.md)
- [Metrics](./metrics.md)
- [Known Issues](../reference/limitations.md#known-issues)
