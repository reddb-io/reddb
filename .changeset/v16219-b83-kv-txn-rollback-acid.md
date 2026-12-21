---
"@reddb-io/cli": patch
---

Fix explicit transaction (`BEGIN ... ROLLBACK` / `SAVEPOINT`) ACID atomicity and isolation for non-versioned KV collections (`KV PUT`, `KV DEL`, `KV INCR`/`DECR`, `KV CAS`, `KV INVALIDATE TAGS`, and batch `INSERT INTO <kv> KV VALUES (...)`): defer transactional store WAL actions, tombstone prior committed versions under the active XID instead of physically deleting them before `COMMIT`, restore prior versions/TTL/tags on rollback, and enforce MVCC visibility on `KV GET` and `KV LIST`.
