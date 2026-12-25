---
"@reddb-io/cli": patch
---

A call that stores a list of items stores all of them or none. When one item was refused, the call answered with an error, but the items before it stayed, so sending the list again stored them twice. This is fixed for `POST /collections/{name}/bulk/nodes`, `bulk/edges`, `bulk/vectors` and `bulk/documents`, the same calls over gRPC, and `bulk_insert` of the client libraries. A server with replicas refuses such a list as a whole if it has more than 65,536 items or needs more than 4 MiB in the replication log. In a cluster, the items before the refused one still stay. (B-1074)
