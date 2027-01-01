---
"@reddb-io/cli": minor
---

Add Google F1 online schema change state machine (`reddb_topology::online_schema`), cluster coordinator and resumable chunked backfill manager (`reddb_server::cluster::online_schema_change`), and non-blocking `IndexLifecycleState` (`DeleteOnly` / `WriteOnly` / `Public`) visibility gating and idempotent backfill support in `IndexStore`.
