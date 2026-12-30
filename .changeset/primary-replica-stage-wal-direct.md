---
"@reddb-io/cli": patch
---

Activate the 2-stage WAL-first replica replication fast path under default primary-replica `RangeAuthority`, upgrade `ReplicaStageWal` (`wal_stage.bin`) to probed sector-aligned `O_DIRECT | O_DSYNC` with CRC-protected `RRW0` padding frames and 4 MiB chunked preallocation, and remove the unconditional 3 ms Stage-2 coalesce delay in `PipelinedReplicaApplier` so synchronous (`ack_n=1`) throughput scales 1.4x-2.5x while preserving sub-millisecond replica visibility lag.
