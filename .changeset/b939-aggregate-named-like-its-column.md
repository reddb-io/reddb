---
"@reddb-io/cli": patch
---

`GROUP BY` uses the column again when an aggregate in the `SELECT` list has the same name. `SELECT MIN(id) AS id FROM t GROUP BY id HAVING COUNT(*) > 0` put all rows into one group, because `id` was taken for the aggregate. The same query without `HAVING` was right. (B-939)
