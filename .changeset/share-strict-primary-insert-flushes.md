---
"@reddb-io/cli": patch
---

Let concurrent table inserts on a replication primary share a disk flush in strict mode. Each insert still waits for its own WAL records to be durable before publication.
