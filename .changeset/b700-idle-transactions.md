---
"@reddb-io/cli": patch
---

An open transaction no longer slows down the queries of other connections. Until now a single `BEGIN` without a `COMMIT`, even one that only read, made nearly every other query wait up to 150 ms and then read the whole table, because it could have changed any table. Now it counts only for the tables it has changed, and nobody waits for a transaction that has already been open for longer than that.
