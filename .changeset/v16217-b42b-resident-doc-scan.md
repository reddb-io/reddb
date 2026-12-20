---
"@reddb-io/cli": patch
---

Extend zero-copy borrowed `RDOC` scanning and morsel-parallel execution (`B-42b`) to resident (unbacked) document collections and resident WAL overlay rows, eliminating per-row JSON re-serialization on HA, Cluster, Serverless, and in-memory document scans while adding safe `B-42c` support for replicated document collections without local contracts.
