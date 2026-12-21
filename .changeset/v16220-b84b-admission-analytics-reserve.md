---
"@reddb-io/cli": patch
---

Add an opt-in, default-OFF analytics concurrency cap and OLTP slot reserve policy (`AnalyticsReservePolicy`) with phase-local per-class admission telemetry and Prometheus `/metrics` gauges/counters inside `transport/execution_admission.rs` (`B-84b`).
