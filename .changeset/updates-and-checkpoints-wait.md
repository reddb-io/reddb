---
"@reddb-io/cli": patch
---

Writes no longer wait an extra quarter of a second when a statement has to start a checkpoint because memory is short. Writes of tables with a foreign key or with versions, and key/value writes inside a transaction, no longer wait up to five seconds beside a checkpoint.
