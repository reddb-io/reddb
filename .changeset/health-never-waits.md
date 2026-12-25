---
"@reddb-io/cli": patch
---

`/health`, `/ready` and `/metrics` no longer wait for a large statement or a checkpoint (B-1133). They waited until the store was free, up to 30 seconds, and then answered `503`, so a container platform could restart a healthy server in the middle of its work. Now they give the last finished report if a new one isn't ready at once; `reddb_metrics_age_seconds` says how old the metrics are. If no report can be made for five minutes, `/health` answers `503`, because then the server hangs.

After a write to the disk has failed, the server refuses all writes until it is started again, and now these pages say so: `/health` answers `503`. On a full disk, where a restart doesn't help, `/health` stays at `200` with the state `degraded`, and `/ready` and `/ready/write` answer `503`.
