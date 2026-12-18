---
"@reddb-io/cli": patch
---

Speed up shard routing and HTTP parameterized query execution with O(log R_coll) binary-search routing in `ShardOwnershipCatalog` and `reddb-client`'s `RoutingCache`, plus a shared bounded DDL-epoch-invalidated prepared AST cache on HTTP `/query`.
