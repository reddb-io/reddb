# Durable commits under concurrent UPDATE

The release diagnostic used one file-backed RedDB runtime per scenario on Windows, grouped
synchronous WAL durability, a 1 GiB memory budget and bounded disk residency. Each fresh database
started with 64 counter rows and an explicit checkpoint. Each operation executed an autocommit RQL
increment through the runtime. Writers used separate connection identities and either each
owned a key or all targeted the same key in one table. The one-writer modes are identical.
Timing started at the common release of the writers and covered runtime requests.

The short diagnostic ran 512 updates in each scenario with the existing 200 µs adaptive
window and with `REDDB_GROUP_COMMIT_WINDOW_US=0`. The long matrix used the zero-window arm.
The eight-writer separate-key case also ran all 46,000 operations with the default window.

## Window comparison

| Eight writers, separate keys | Default 200 µs | Zero window |
| --- | ---: | ---: |
| p99 request latency (ms) | 151.50 | 68.30 |
| Throughput (ops/s) | 63 | 618 |
| Mean caller wait for durable WAL (ms) | 15.49 | 1.36 |
| Mean WAL worker sync (ms) | 1.26 | 1.11 |
| WAL coordinator syncs | 46,276 | 46,164 |

## Concurrency with zero window

| Writers | Keys | p99 (ms) | Ops/s | WAL coordinator syncs |
| ---: | --- | ---: | ---: | ---: |
| 1 | separate | 6.58 | 616 | 46,145 |
| 8 | separate | 68.30 | 618 | 46,164 |
| 8 | same | 27.91 | 703 | 46,159 |
| 32 | separate | 91.13 | 671 | 46,158 |
| 32 | same | 80.08 | 751 | 46,145 |
| 64 | separate | 168.09 | 688 | 46,143 |
| 64 | same | 99.94 | 834 | 46,138 |

## Queue and sync observations

The probe counted 369,328 returns from WAL durability waits and 0 wakes that
left a caller still waiting for its LSN. The separate row-publication queue accepted
0 requests and had 0 wakes without progress in this workload.
The table UPDATE path holds its table-level read-modify-write lock from target selection
through persisting the replacement. Concurrent writers to distinct keys in the same table
therefore reach the WAL one at a time in this case. Each commit paid approximately one WAL
coordinator sync. Waking waiters selectively is a hypothesis for a workload that gets multiple
commits into the WAL queue at once.

The caller's WAL wait includes coalescing, scheduling and sync. The worker sync starts after
the append and includes draining its write buffer and the file durability barrier. Total
coordinator sync counts also include syncs made outside the profiled worker interval. These
aggregate counters and timings describe the phases of the workload. Request p99 gives the
tail end to end.

[Table-level UPDATE lock](../../../crates/reddb-server/src/runtime/impl_dml.rs#L2226)
? [WAL group commit](../../../crates/reddb-server/src/storage/unified/store/commit.rs#L1789)

## Recovery and reproduction

The long runs acknowledged 368,000 increments. In every scenario the writer process
exited immediately after recording the acknowledgements without running database shutdown or
destructors. The parent opened the database and checked the expected counter on every key.
It then checkpointed, opened the file again and repeated the checks.

```powershell
$env:REDDB_COMMIT_BENCH_REPORT = 'C:/path/to/results.json'
$env:REDDB_GROUP_COMMIT_WINDOW_US = '0'
cargo test --release --locked -p reddb-io-server --lib persistent_commit_matrix -- --ignored --nocapture
```

Use `REDDB_COMMIT_BENCH_CASE=8-separate` for the focused pair and clear
`REDDB_GROUP_COMMIT_WINDOW_US` for the default arm. The harness records request latencies,
counters and verified scenarios. Use `REDDB_COMMIT_BENCH_OPERATIONS=512` for the short run.

[Measurement summaries and raw counters](../../../bench/results/durable-commit-2026-11-30/diagnostic.json)
