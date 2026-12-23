---
"@reddb-io/cli": patch
---

Fix cached answers that missed a later write. For up to 30 seconds, the same statement could return its previous answer after the data had changed. This affected `MATCH`, `GRAPH` commands and graph functions, `JOIN GRAPH`, `SELECT` with a subquery in `WHERE` or `HAVING`, `SEARCH` without a collection, and `HLL`, `SKETCH` and `FILTER` reads. Stored data was never affected.
