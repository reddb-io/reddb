---
"@reddb-io/cli": patch
---

A checkpoint that had to copy a whole table no longer makes the next checkpoints copy it again. This happened while a transaction that had replaced or deleted a row was open, and writers waited for every copy.
