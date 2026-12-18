---
"@reddb-io/cli": patch
---

Preserve cluster-replicated HLL/Sketch/Filter collection state across restarts and avoid mutating replicated probabilistic collections during local checkpoints, and enable `TCP_NODELAY` on unified service-router, gRPC server, and Rust client sockets.
