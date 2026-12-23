---
"@reddb-io/cli": patch
---

Fix cached answers that missed a later write. For up to 30 seconds, the same statement could return its previous answer after the data had changed. This affected `MATCH`, `GRAPH` commands and graph functions, `JOIN GRAPH`, `SELECT` with a subquery in `WHERE` or `HAVING`, `SEARCH` without a collection, and `HLL`, `SKETCH` and `FILTER` reads. `NOW()`, `CURRENT_TIMESTAMP`, `CURRENT_TIME` and `KV('collection', 'key')` in a `SELECT` could also repeat an old value. So could `UUIDV7 ()` and `GEN_RANDOM_UUID ()` with a space before the parenthesis. Stored data was never affected.
