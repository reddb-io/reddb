---
"@reddb-io/cli": patch
---

A `SELECT` by a unique key no longer waits for other clients that change rows of the same table. It could wait up to 150 ms and then read the whole table. This met every client with a login and every prepared statement. A prepared `SELECT ... WHERE key = $1` also takes the same short way now as one that is sent whole (B-1020).
