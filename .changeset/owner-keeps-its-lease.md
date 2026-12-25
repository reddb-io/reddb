---
"@reddb-io/cli": patch
---

A cluster without `REDDB_CLUSTER_VOTERS` no longer moves the data of a healthy member because one heartbeat answer came late. The default time was shorter than the pause between two heartbeats; it now follows the lease, as with `REDDB_CLUSTER_VOTERS`. A lower `REDDB_CLUSTER_FAILOVER_MS` is raised, with a line in the server log (B-1105).
