---
"@reddb-io/cli": patch
---

`LIMIT` returns every row it should when a query combines indexed conditions with another condition. `SELECT ... WHERE a > 1 AND b < 100 AND c = 3 LIMIT 10` could return too few rows or none, because an index lookup stopped at the `LIMIT` before all conditions were checked. Queries with `ORDER BY` or `OFFSET` were not affected. A lookup in a two-column index made by `CREATE INDEX CONCURRENTLY` no longer stops at 200,000 rows, which also left rows behind in `UPDATE` and `DELETE`.
