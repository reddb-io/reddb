---
"@reddb-io/cli": patch
---

Expose distinct replica readiness/lag/resync/halted states on `/health/ready` returning HTTP 503 when apply is halted or diverged (B-08), and add true sharded-cluster readiness telemetry (`ClusterReadinessSnapshot` covering quorum lease, catalog version, range counts, and incomplete snapshot installs) returning HTTP 503 while local range installs are incomplete or quorum lease is unavailable (B-09).
