---
"@reddb-io/cli": patch
---

When a primary stores a write but cannot write its replication log, the client now gets the error `commit_uncertain`: the write is stored on this server, but not confirmed for replicas, and must not simply be repeated. HTTP answers `504` and gRPC `DEADLINE_EXCEEDED`. Before, most clients got `internal error; see the server log`, although the write was stored. The error for a missed replica confirmation has the same new text.
