---
"@reddb-io/cli": patch
---

A call that stores a list of items stores all of them or none. When one item was refused, the call answered with an error, but the items before it stayed, so sending the list again stored them twice. This is fixed for `POST /collections/{name}/bulk/nodes`, `bulk/edges`, `bulk/vectors` and `bulk/documents`, the same calls over gRPC, and `bulk_insert` of the client libraries. A server with replicas refuses a list of more than 65,536 of these items before it stores the first one. (B-1074)
