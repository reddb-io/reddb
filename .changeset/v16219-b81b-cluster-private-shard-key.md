---
"@reddb-io/cli": patch
---

Preserve HASH and BTREE index plans on clustered scatter-gather reads by evaluating range ownership privately against matched visible entities instead of injecting an alias projection for the shard column (`body` / `__reddb_shard_key`), preventing full-table scans and avoiding materializing or exposing private shard columns.
