---
"@reddb-io/cli": patch
---

In a cluster, a read failed with "range ownership changed during distributed read" after 16 seconds whenever one server had more than 4 MiB to answer, also with a `LIMIT`. Servers now accept answers from each other up to the limit that they send with (`REDDB_GRPC_MAX_MESSAGE_BYTES`, 32 MiB unless set). A larger answer is refused at once with a message that says so, and no server counts as lost because of it. The gRPC client of the Rust library and of `red` accepts the same size; until now it refused an answer above 4 MiB (B-1210).
