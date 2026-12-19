---
"@reddb-io/cli": patch
---

Eliminate Primary double `.rdb` WAL fsyncs on autocommit single-row inserts by fusing the data row and `RBO1` replication outbox into one atomic `TxCommitBatch`, and store replica relay manifests and pending tails as raw `Value::Blob` (with automatic C3 TOAST compression) to cut replica write amplification.
