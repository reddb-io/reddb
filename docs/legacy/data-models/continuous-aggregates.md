# Continuous aggregates

Use a continuous aggregate to read a summary for a time bucket without
scanning the source rows on every request. A refresh folds samples into
buckets. A query reads one stored value by bucket start and alias.

For results grouped by several fields, such as service and minute, use
a [materialized view](../query/views.md) instead.

## Register a five-minute average

The registration is stored in the database and is there after a restart. The
buckets are not: `CA_QUERY` returns `NULL` until the next `CA_REFRESH`, which
reads the source table again. If older source rows were deleted, their buckets
don't come back. On a read-only server or a replica, a registration lasts until
the next restart.

```sql
CREATE TABLE cpu_samples (
  id INTEGER PRIMARY KEY, ts BIGINT NOT NULL, load DOUBLE PRECISION NOT NULL
);
INSERT INTO cpu_samples (id, ts, load)
VALUES (1, 5000000000, 10.0), (2, 65000000000, 20.0);

SELECT CA_REGISTER('five_min_load', 'cpu_samples', '5m',
                   'avg_load', 'avg', 'load', '1m', '1d') AS ok;
```

The first three arguments name the aggregate, source table and bucket width.
The next three give the output alias, operation and source field. Use a
different aggregate name for each measure. Supported operations include
`avg`, `min`, `max`, `sum`, `count`, `first` and `last`.

The last two arguments control refresh. The one-minute lag gives late
samples time to arrive. The one-day limit bounds the time range a single
refresh can process.

## Refresh and read a bucket

The sample timestamps are in nanoseconds, five and 65 seconds after the
Unix epoch. Pass a fixed time ten minutes after the epoch so both samples
fall in a closed bucket. For live data, omit the second argument to use
the server clock.

```sql
SELECT CA_REFRESH('five_min_load', 600000000000) AS absorbed;
SELECT CA_QUERY('five_min_load', 0, 'avg_load') AS avg_load;
```

The first refresh absorbs two samples. The bucket starting at zero has an
average of `15.0`. To inspect progress, list registrations and check the
last refreshed bucket before reading a newer one.

```sql
SELECT CA_LIST();
SELECT CA_STATE('five_min_load');
```

## Remove the aggregate

```sql
SELECT CA_DROP('five_min_load') AS ok;
```

This removes the registration and its bucket data. The source rows remain.

## Permissions

On a server with login, every call is checked with the rights of the user who
runs it, not those of whoever registered the aggregate.

- `CA_REGISTER`, `CA_REFRESH`, `CA_QUERY` and `CA_STATE` need `SELECT` on the
  source table, including the aggregated column.
- `CA_LIST` leaves out the aggregates whose source table the user can't
  `SELECT`.
- `CA_DROP` needs the right to drop the aggregate, as `DROP VIEW` does for a
  view. So does `CA_REGISTER` with a name that is already taken, unless the
  aggregate has the same definition and no buckets yet. An application can
  therefore register its aggregates at every start.
- The call is refused if the source table has tenancy or row policies, or if
  the aggregated column is masked for the user. An aggregate reads every row
  as it is stored, so use `SELECT` with `GROUP BY` there.

## Related queries

To merge summaries across intervals, see
[approximate aggregates and mergeable rollups](../query/select.md#approximate-aggregates--mergeable-rollups-tier-b-sql-analytics).
