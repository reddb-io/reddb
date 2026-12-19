---
"@reddb-io/cli": patch
---

Fix RedWire inline `block_in_place` Tokio I/O starvation in cluster and primary-replication modes (`B-29`) while keeping standalone and read-replica paths inline, and deduplicate `/metrics` resource telemetry onto `HardwareEnvelope` / `AutoTuningPlan`.
