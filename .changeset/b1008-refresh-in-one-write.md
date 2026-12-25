---
"@reddb-io/cli": patch
---

`REFRESH MATERIALIZED VIEW` on a primary now saves the new rows and what it sends to its replicas in one step. Before, a replica could keep the older rows of the view after a crash of the primary.
