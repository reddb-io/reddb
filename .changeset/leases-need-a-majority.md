---
"@reddb-io/cli": patch
---

In a cluster of five or more servers without `REDDB_CLUSTER_VOTERS`, a leader that lost the majority no longer lets the servers it still reaches write (B-1105).
