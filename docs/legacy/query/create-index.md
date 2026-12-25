# CREATE INDEX

Create secondary indexes on collections for faster queries. For measured examples, and for queries
that no index makes fast yet, see [Make Queries Fast](./make-queries-fast.md).

## Syntax

```sql
CREATE [UNIQUE] INDEX [IF NOT EXISTS] <name> ON <table> (<columns>) [USING <method>]
DROP INDEX [IF EXISTS] <name> ON <table>
```

## Index Methods

### BTREE (Default)

Balanced tree index. Best for range queries (`<`, `>`, `BETWEEN`).

```sql
CREATE INDEX idx_created ON events (created_at)
CREATE INDEX idx_price ON products (price) USING BTREE
```

**Best for:** Conditions with a range that fits a small part of the rows.
**Limit:** `ORDER BY` with `LIMIT` and no such condition reads the whole table, also with this
index. [Add a lower limit](./make-queries-fast.md#the-newest-rows-of-a-table).
**Complexity:** O(log n) lookup, insert, delete.

> **v1.60.6 to v1.62.23:** restart the server after you create a `BTREE` or
> `UNIQUE` index on one column. Until then, conditions on that column can miss
> rows. See [Known Issues](/reference/limitations.md#known-issues).

### HASH

Hash table index for exact matches (`=` and `IN`).

```sql
CREATE INDEX idx_email ON users (email) USING HASH
CREATE UNIQUE INDEX idx_api_key ON tokens ("key") USING HASH
```

Put names like `key` in quotes. Without them, the `UNIQUE` index
[accepts duplicates](/reference/limitations.md#known-issues).

**Best for:** `WHERE col = value` queries, primary key lookups, unique constraints.
**Complexity:** O(1) average lookup.
**Trade-off:** Cannot do range queries or ordering.

### BITMAP

Roaring bitmap index for columns with few different values.

```sql
CREATE INDEX idx_status ON orders (status) USING BITMAP
```

**Use `HASH` instead for now.** In our tests with 100,000 rows, a `BITMAP` index made neither
`WHERE status = …` nor `COUNT(*)` nor `GROUP BY` faster. The results were correct.

### H3

H3 spatial index. Encodes a geographic point to a 64-bit hexagonal cell id and stores it in the disk-paged sorted index, so spatial queries prune to a ring of cells instead of scanning.

```sql
CREATE INDEX idx_location ON sites (location) USING H3
CREATE INDEX idx_location ON sites (location) USING H3 (9)   -- explicit resolution, 0..=15
```

Indexes `GEOPOINT` columns and document fields holding a `{lat, lon}` object or a GeoJSON `Point`, including dotted paths (`telemetry.gps`). The resolution defaults to `9`. `USING SPATIAL` is an alias for the default spatial backend, which is H3 at resolution 9.

**Best for:** Radius search, bounding box queries, nearest-neighbor, polygon geofences. See the [Spatial Search guide](/guides/spatial-search.md).
**Complexity:** O(cover + candidates) — the index is a pure optimization, so results match a full scan exactly.

> `USING RTREE` was removed. The in-RAM R-tree indexed nothing and served no queries; use `USING H3`. See [Migration note](/guides/spatial-search.md#migration-note-using-rtree-was-removed).

## Choosing the Right Index

| Query Pattern | Index Type |
|:--------------|:-----------|
| `WHERE id = 42` | none for a `PRIMARY KEY`, otherwise HASH |
| `WHERE price > 100` | BTREE |
| `WHERE status = 'refunded'`, a small part of the rows | HASH |
| `SEARCH SPATIAL RADIUS 48.85 2.35 10.0 ...` | H3 |
| `GROUP BY category` | none needed |

## Unique Indexes

```sql
CREATE UNIQUE INDEX idx_email ON users (email) USING HASH
```

Unique indexes reject duplicate values on insert. Works with HASH and BTREE methods.

## IF NOT EXISTS / IF EXISTS

```sql
CREATE INDEX IF NOT EXISTS idx_email ON users (email) USING HASH
DROP INDEX IF EXISTS idx_email ON users
```

**Use a new name for every index.** Without `IF NOT EXISTS`, `CREATE INDEX` replaces an index
of the same name on the same table, without an error. When the old one was `UNIQUE`, the table
accepts duplicates from then on.

## Indexes and transactions

**While a transaction is open, queries don't use indexes.** Run single statements without
`BEGIN`. [Keep transactions short](./make-queries-fast.md#keep-transactions-short)

## See Also

- [CREATE TABLE](/query/create-table.md) -- Creating collections
- [Spatial Search guide](/guides/spatial-search.md) -- The complete H3 surface, end to end
- [Spatial Search reference](/query/spatial-search.md) -- `SEARCH SPATIAL` grammar
- [B-Tree Index](/engine/btree.md) -- B-tree internals
