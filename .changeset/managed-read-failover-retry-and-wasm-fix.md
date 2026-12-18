---
"@reddb-io/cli": patch
---

Allow idempotent forwarded point and scatter reads in managed clusters to wait for owner reassignment instead of returning `HTTP 504 forward_uncertain` during node stop/failover, and gate cluster coordinator detection cleanly for WASM browser builds.
