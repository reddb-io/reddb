---
"@reddb-io/cli": patch
---

Wire `AutoTuningPlan` into HTTP/execution admission defaults (fixing B-30 `execution_queue_full` on 4-core nodes), align default managed-cluster timing constants across all `FailoverProfile` presets (fixing B-31 out-of-the-box K3s cluster startup), wire `SnapshotApplyGate` concurrency to `AutoTuningPlan::snapshot_apply_concurrency`, and 64-byte cache-line-pad `SingleFlightReadCoalescer` shards and atomic counters to prevent false sharing.
