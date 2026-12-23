---
"@reddb-io/cli": patch
---

`COUNT(*)`, `GROUP BY` and the other aggregates work over a query in `FROM` and over `WITH`. Before, `SELECT COUNT(*) FROM (SELECT ...) d` failed with `not found: __subq_d`.
