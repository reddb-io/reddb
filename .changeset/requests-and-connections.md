---
"@reddb-io/cli": patch
---

A transaction must fit into one HTTP request or gRPC call. `BEGIN` alone is refused there: send `BEGIN ... COMMIT` in one gRPC batch, or use RedWire or PostgreSQL. Connections end when their user is removed or changed, or their login expires.
