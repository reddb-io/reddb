---
"@reddb-io/cli": patch
---

Wave 5F-C Stress Overload Admission & Reconnect-Storm Shield: add FIFO transaction-grain admission permits (`TransactionAdmissionGate` / `TransactionPermit`, auto-sized from `HardwareEnvelope` with reserved admin/health bypass slots to eliminate admission-vs-lock-inversion deadlocks under 100–1000 concurrent clients), add a bounded pre-auth reconnect-storm handshake queue (`PreAuthAdmission` + `OverloadReason::{TransactionQueueFull, PreAuthStormShed}`), upgrade `CollectionContractCache` with single-flight cold-start/post-DDL rebuild coalescing, add a shared immutable `Arc` L2 catalog/schema descriptor cache with per-key single-flight build locks (`SharedSchemaL2Cache`), and export live admission shield counters on `/metrics`.
