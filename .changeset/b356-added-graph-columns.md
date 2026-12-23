---
"@reddb-io/cli": patch
---

A condition on a column added to a graph with `ALTER TABLE ... ADD COLUMN` now reads its value. Before, `SELECT`, `UPDATE` and `DELETE` could read it as `NULL`, so `WHERE town = 'Rio'` found nothing and `UPDATE g NODES SET ... WHERE town IS NULL` changed every node. It happened at once with the first added column, and with all added columns after a restart.
