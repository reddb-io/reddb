---
"@reddb-io/cli": patch
---

After `ALTER TABLE ... ADD COLUMN`, rows inserted with the new column show its value at once. Before, a `SELECT` that named its columns and had a `WHERE` showed `NULL` until the next restart. `INSERT ... SELECT` stored that `NULL`, and an `UPDATE` or `DELETE` that chose rows with a subquery, such as `WHERE id IN (SELECT id FROM t WHERE ... ORDER BY new_column LIMIT 1)`, could change the wrong row.
