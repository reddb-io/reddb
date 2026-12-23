# Bitmap Index

Roaring bitmap index for columns with few different values. Uses the `roaring` crate for
compressed bitmaps.

> [!NOTE]
> **Use a `HASH` index instead for now.** In our tests on v1.62.24 with 100,000 rows, a `BITMAP`
> index made neither `WHERE status = …` nor `COUNT(*)` nor `GROUP BY` faster. The results were
> correct. See [Make Queries Fast](../query/make-queries-fast.md).

## Creating

```sql
CREATE INDEX idx_status ON orders (status) USING BITMAP
```

## How It Works

Each distinct value gets a roaring bitmap of entity offsets. Operations like AND, OR, and NOT are CPU-native bitwise operations on compressed bitmaps.

```
status = "active"   → bitmap {0, 1, 5, 7, 12, ...}
status = "inactive" → bitmap {2, 8, 9, ...}
status = "pending"  → bitmap {3, 4, 6, 10, 11, ...}
```

## When NOT to Use

- High-cardinality columns (> 1000 distinct values) -- use Hash or B-tree instead
- Range queries -- use B-tree
- Spatial queries -- use H3

## See Also

- [CREATE INDEX](/query/create-index.md) -- Index creation syntax
- [Hash Index](/engine/hash-index.md) -- High-cardinality exact match
- [B-Tree Index](/engine/btree.md) -- Range queries
