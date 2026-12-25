---
"@reddb-io/cli": patch
---

A cluster without `REDDB_CLUSTER_VOTERS` could give the data of a healthy member to another one because one heartbeat answer came late, and writes that were already confirmed could then be missing. The default time for this was shorter than the pause between two heartbeats. It now follows the lease, as with `REDDB_CLUSTER_VOTERS`, and a lower `REDDB_CLUSTER_FAILOVER_MS` is raised with a line in the server log. The lease now starts at the last answer that the leader got from the member, so a heartbeat that arrives late no longer extends it.

After a member dies, its part of the data therefore takes no writes for about 20 seconds with the default profile (14 to 22 measured) and 13 seconds with the aggressive one, instead of 1 to 2. The lease in such a cluster is shorter than before to keep this time low: 10 seconds instead of 30 with the default profile (B-1105).
