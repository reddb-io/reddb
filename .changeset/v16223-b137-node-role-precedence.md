---
"@reddb-io/cli": patch
---

`red server` now honors `REDDB_NODE_ROLE` and `--node-role` when `--role` is not passed. Before, primaries and replicas configured this way, including those from the Helm chart, ran as separate standalone databases and did not replicate. An explicit `--role` still takes precedence.

**Before upgrading primary-replica deployments:** if replicas were started without `red replica` or `--role replica`, save any data written directly to them, then empty their volumes so that they copy the primary on first start. A replica that keeps its old volume reports `healthy` but is missing the primary's earlier rows. Replicas now need a reachable primary to start, plus replication credentials if the primary requires auth.
