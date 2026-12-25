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

Balanced tree index. Best for range queries (`<`, `>`, `BETWEEN`) and for the first or last rows
in an order.

```sql
CREATE INDEX idx_created ON events (created_at)
CREATE INDEX idx_price ON products (price) USING BTREE
```

**Best for:** Conditions with a range that fits a small part of the rows, `IS NULL`, and
`ORDER BY` with `LIMIT`. Some statements of the last kind
[still read the whole table](./make-queries-fast.md#the-newest-rows-of-a-table).
**Rows without a value** are in the index too. If an index was created by an older version and
the table has such rows, drop the index and create it again. Until then the answers are right,
but some queries read the whole table.
**Complexity:** O(log n) lookup, insert, delete.

### HASH

Hash table index for exact matches (`=` and `IN`).

```sql
CREATE INDEX idx_email ON users (email) USING HASH
CREATE UNIQUE INDEX idx_api_key ON tokens (key) USING HASH
```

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
| `WHERE paid_at IS NULL`, a small part of the rows | BTREE |
| `ORDER BY created_at DESC LIMIT 10` | BTREE |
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

`CREATE INDEX` with the name of an index that the table already has is an error. With
`IF NOT EXISTS`, the old index stays as it is. To change an index, drop it first.

## Indexes and transactions

Queries inside `BEGIN ... COMMIT` use the same indexes as outside. With
`BEGIN ISOLATION LEVEL SERIALIZABLE` they read the whole table.
[Keep transactions short](./make-queries-fast.md#keep-transactions-short)

## See Also

- [CREATE TABLE](/query/create-table.md) -- Creating collections
- [Spatial Search guide](/guides/spatial-search.md) -- The complete H3 surface, end to end
- [Spatial Search reference](/query/spatial-search.md) -- `SEARCH SPATIAL` grammar
- [B-Tree Index](/engine/btree.md) -- B-tree internals
