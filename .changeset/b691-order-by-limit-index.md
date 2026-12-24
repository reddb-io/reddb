---
"@reddb-io/cli": patch
---

`ORDER BY column LIMIT n` can now read from either end of a `BTREE` index on that column. This also works with `OFFSET` and filters on other columns.

- With `NULLS FIRST`, the default for `DESC`, this optimization requires a value for every row in the range. After reopening a database, the first such query can read the entire index to verify coverage. Later queries can reuse that check.
- The query includes ties at the edge of a page. If too few rows pass the filter, it falls back to the usual plan.
