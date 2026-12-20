---
"@reddb-io/cli": patch
---

Pilot direct local execution for eligible single-key cluster reads on range owners (`B-66`), bypassing single-flight wave serialization and per-read `SingleFlightKey` heap allocations on `RouteDecision::Local` while preserving 100% of owner/epoch/generation/MVCC/RLS fencing and next-wave single-flight coalescing on `RouteDecision::Forward`, plus cache-line-striped atomic shadow telemetry (`ReadCoalescerTelemetry`) and `REDDB_CLUSTER_LOCAL_READ_COALESCING` rollback toggle.
