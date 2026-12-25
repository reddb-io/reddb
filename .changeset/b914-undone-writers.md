---
"@reddb-io/cli": patch
---

Indexes and unique keys stay right when transactions that change the same rows are rolled back. Until now, a row could be missing from an index after a `ROLLBACK` until the next restart, and a unique key could be stored twice: during the `ROLLBACK`, or while the transaction that had deleted or changed the key was still open. Another connection that wants the key of an open transaction now gets a serialization conflict (`40001`) and can try again.
