---
"@reddb-io/cli": patch
---

Use indexes inside of a transaction. Between `BEGIN` and `COMMIT`, every `SELECT`, `UPDATE` and `DELETE` with an indexed condition read the whole table. Now they use the index, also for rows that the transaction itself changed, as long as nobody else changed the table since `BEGIN`. Serializable transactions still read the table.
