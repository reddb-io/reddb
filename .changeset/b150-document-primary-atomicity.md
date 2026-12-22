---
"@reddb-io/cli": patch
---

Commit multi-row document inserts and their replication records together so a rejected statement cannot leave partial data on replicas.
