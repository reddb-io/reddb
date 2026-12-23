---
"@reddb-io/cli": patch
---

`LIMIT` without `ORDER BY` returns every row it should. Two kinds of queries could return too few rows, or none: `SELECT ... WHERE n >= 0 LIMIT 10` on an indexed column after a `DELETE`, because deleted rows counted towards the limit, and `SELECT ... WHERE a > 1 AND b < 100 AND c = 3 LIMIT 10` with several indexes, because the index lookup stopped before all conditions were checked. A lookup in a two-column index made by `CREATE INDEX CONCURRENTLY` no longer stops at 200,000 rows, which also left rows behind in `UPDATE` and `DELETE`. Over binary RedWire, `WHERE c = 7` with an index now finds rows in `BIGINT`, `FLOAT`, `DATE` and `TIMESTAMP` columns.
