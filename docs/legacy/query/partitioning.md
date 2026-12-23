# Partitioning

RedDB can record that a table is split by RANGE, LIST or HASH, and which child table belongs
to which part. **It doesn't move rows yet:** a row that you insert into the parent stays in
the parent, and a query on the parent doesn't read the children.

> [!IMPORTANT]
> Write to the right child yourself, and read from the children that you need. If you want the
> database to split and delete old data for you, use a
> [hypertable](../data-models/hypertables.md).

## Declaring a partitioned parent

```sql
CREATE TABLE events (
  id BIGINT,
  ts TIMESTAMP,
  payload JSON
) PARTITION BY RANGE (ts);
```

## Partition strategies

### Range

Good for time-series where each partition covers a date window.

```sql
CREATE TABLE events (id BIGINT, ts TIMESTAMP, payload JSON)
  PARTITION BY RANGE (ts);

CREATE TABLE events_2025_q4 (id BIGINT, ts TIMESTAMP, payload JSON);
CREATE TABLE events_2026_q1 (id BIGINT, ts TIMESTAMP, payload JSON);

ALTER TABLE events ATTACH PARTITION events_2025_q4
  FOR VALUES FROM ('2025-10-01') TO ('2026-01-01');

ALTER TABLE events ATTACH PARTITION events_2026_q1
  FOR VALUES FROM ('2026-01-01') TO ('2026-04-01');
```

### List

Good for fixed enumerations like region, status, or product category. Only one value for each
child works today. A list such as `IN ('us', 'ca')` is not available yet.

```sql
CREATE TABLE orders (id BIGINT, region TEXT, total DECIMAL)
  PARTITION BY LIST (region);

CREATE TABLE orders_us (id BIGINT, region TEXT, total DECIMAL);
CREATE TABLE orders_br (id BIGINT, region TEXT, total DECIMAL);

ALTER TABLE orders ATTACH PARTITION orders_us FOR VALUES IN ('us');
ALTER TABLE orders ATTACH PARTITION orders_br FOR VALUES IN ('br');
```

### Hash

You can declare the parent:

```sql
CREATE TABLE metrics (id BIGINT, host TEXT, value DOUBLE)
  PARTITION BY HASH (host);
```

Attaching children with `FOR VALUES WITH (MODULUS …, REMAINDER …)` is not available yet.

## Detaching

```sql
-- remove the entry, keep the child table and its rows
ALTER TABLE events DETACH PARTITION events_2025_q4;

-- delete the child table and its rows
DROP TABLE events_2025_q4;
```

Neither statement touches rows that are in the parent.

## Registry storage

Partition metadata is persisted in `red.config`:

- `partition.{parent}.by` — kind (`range` / `list` / `hash`)
- `partition.{parent}.column` — partition key
- `partition.{parent}.children.{child}` — the bounds of the child, as text

This means partition topology survives restart without any extra
rehydration logic.

## Partitioning vs cluster sharding

Logical partitioning and cluster sharding are related but not the same thing.

`PARTITION BY RANGE`, `LIST`, and `HASH` describe the layout of a table. Today they are only
a record: they don't choose the child for a row, and the planner doesn't use them.

Cluster sharding is a physical ownership model for multi-writer clusters. The
cluster owns cataloged shard/ranges with an owner, replicas, bounds, and
ownership epoch. A hash-sharded cluster collection is still represented as
ranges over a hash token space; the ownership catalog remains the live source of
truth for routing, failover, split, move, and rebalance.

See [Cluster Sharding Contract](../architecture/cluster-sharding.md) for the
range-vs-hash contract and current implementation boundary.

## Current status

| Feature | State |
|---|---|
| `PARTITION BY` on the parent | Works |
| `ATTACH PARTITION` with `FROM … TO …` or one value in `IN (…)` | Works |
| `DETACH PARTITION` | Works |
| Several values in `IN (…)`, `MODULUS` and `REMAINDER` | Not available yet |
| Rows inserted into the parent go to a child | Not available yet: they stay in the parent |
| A query on the parent reads the children, or skips some | Not available yet |

## Recipe: rolling retention window

This works when your application writes each quarter to its own child table. Dropping the
child removes its rows at once:

```sql
ALTER TABLE events DETACH PARTITION events_2025_q4;
DROP TABLE events_2025_q4;
```

## See also

- [CREATE TABLE](create-table.md)
- [Maintenance (VACUUM / ANALYZE)](maintenance.md)
