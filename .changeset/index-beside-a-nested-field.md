---
"@reddb-io/cli": patch
---

An index on `org` no longer hides rows from a condition on `deep.org`, a field inside an object. Before, such a condition looked in the index on `org`, so `SELECT`, `UPDATE`, `DELETE` and subqueries missed rows, and `NOT IN (SELECT ... WHERE deep.org = ...)` accepted too many.
