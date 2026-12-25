---
"@reddb-io/cli": patch
---

`COUNT`, `SUM`, `MIN`, `MAX`, `AVG`, `GROUP BY`, `HAVING`, `DISTINCT` and window functions now work directly on the `red.*` lists, for example `SELECT COUNT(*) FROM red.collections`. Until now they returned one row per entry, with `null` instead of the number.
