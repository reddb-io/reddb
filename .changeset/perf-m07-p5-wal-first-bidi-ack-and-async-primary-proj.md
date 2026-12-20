---
"@reddb-io/cli": patch
---

Accelerate Primary+Replica replication (`M-07` Part 5): publish outbox-backed Primary logical records directly into `wal_buffer` and wake `StreamWalBidi` immediately while offloading duplicate `wal/<seg>` + `logical.wal` projection writes and amortized `sync_data()` barriers to an ordered background projection worker (`PrimaryProjectionWorker`); add a sequential `RRW1` CRC-protected `ReplicaStageWal` (`wal_stage.bin`) and 2-stage pipelined multi-thread `StreamWalBidi` replica loop (`PipelinedReplicaApplier`) that emits inline binary `WalStreamBidiAck { durable_lsn }` immediately after sequential staging `fdatasync` while coalescing and applying batches into `.rdb` and waking `LsnWaitRegistry` (`WAIT FOR LSN`) in parallel, with full crash and failover-promotion replay recovery inside `validate_replica_relay_history`.
