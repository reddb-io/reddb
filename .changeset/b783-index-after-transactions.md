---
"@reddb-io/cli": patch
---

Reads keep using an index after a transaction that deleted rows is committed, and after one that inserted rows is rolled back. Until the next checkpoint, a query over the changed values read the whole table instead.
