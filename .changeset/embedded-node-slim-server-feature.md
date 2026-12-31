---
"@reddb-io/sdk": patch
"@reddb-io/cli": patch
---

Add a default-enabled `server` feature to `reddb-io-server` so embedded native builds (`drivers/node`) compile directly against the core storage and query engine without server transports, cluster coordination, gRPC/HTTP/TLS stacks, or CLI layers, shrinking the release Node addon binary and dependency graph.
