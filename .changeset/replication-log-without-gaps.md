---
"@reddb-io/cli": patch
---

A write on a primary no longer ends with `replication publication is pending` because another client had already sent it to the replicas. If the replication log cannot be written for a moment, the server first adds what is missing before it writes anything newer. Before, a primary could refuse to start with `wal record lsn ... is before segment end ...`.
