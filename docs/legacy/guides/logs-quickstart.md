# Logs quickstart

Store requests in daily chunks, count errors by service and minute, then
cache the result for a dashboard. Start with an unused collection name.

## 1. Create the log

```sql
CREATE HYPERTABLE logs TIME_COLUMN ts CHUNK_INTERVAL '1d';
```

The hypertable creates the collection. The timestamp is in Unix nanoseconds.
For a live stream, append `TTL '30d'` to the declaration to expire whole
chunks once their newest sample ages out. This example keeps the fixed
sample data until you remove it. See [Partition TTL](../data-models/partition-ttl.md).

## 2. Insert two requests

Store the start of the minute as `bucket` on each row. In a live writer,
use current timestamps and compute `bucket = ts - (ts % 60000000000)`
with integer arithmetic.

```sql
INSERT INTO logs (ts, bucket, service, severity, message, trace_id) VALUES
  (1710000000000000000, 1710000000000000000, 'api', 2, 'ok', 't1'),
  (1710000001000000000, 1710000000000000000, 'api', 4, 'timeout', 't2');
```

## 3. Count errors by minute

Both requests fall in the same minute. Only the timeout meets the error
threshold of four.

```sql
SELECT bucket, service, COUNT(*) AS hits,
       SUM(CASE WHEN severity >= 4 THEN 1 ELSE 0 END) AS errors
FROM logs
GROUP BY bucket, service
ORDER BY bucket;
```

| bucket | service | hits | errors |
| --- | --- | --- | --- |
| 1710000000000000000 | api | 2 | 1 |

## 4. Refresh a dashboard

```sql
CREATE MATERIALIZED VIEW logs_1m AS
SELECT bucket, service, COUNT(*) AS hits,
       SUM(CASE WHEN severity >= 4 THEN 1 ELSE 0 END) AS errors
FROM logs
GROUP BY bucket, service
REFRESH EVERY 1 m;

REFRESH MATERIALIZED VIEW logs_1m;
SELECT bucket, service, hits, errors FROM logs_1m ORDER BY bucket;
```

The manual refresh populates the dashboard immediately. The schedule
reruns the query every minute, so expired rows disappear from the next
refresh. For incremental summaries of a single measure, see
[Continuous aggregates](../data-models/continuous-aggregates.md).

## Next steps

- [Using RedDB for logs](./using-reddb-for-logs.md) covers HTTP ingestion, trace lookups and dashboards.
- [Vector search](./vector-search.md) explains how to search an indexed collection by similarity.
