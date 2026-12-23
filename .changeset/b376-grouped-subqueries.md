---
"@reddb-io/cli": patch
---

Fix `GROUP BY`, aggregates and `DISTINCT` inside `WITH` and `FROM (SELECT ...)`. They were ignored without an error. `WITH g AS (SELECT note, COUNT(*) AS c FROM t GROUP BY note) SELECT * FROM g` returned one line per row of the table with `c` as `null`, and `INSERT ... SELECT` from such a query stored those rows. The inner query now gives the same rows as on its own.
