---
"@reddb-io/cli": patch
---

A transaction with savepoints becomes visible in one step (B-1209). Until now, `COMMIT` made the changes after each savepoint visible one after the other, so a `SELECT` or `BEGIN` in that moment could see a part of the transaction.
