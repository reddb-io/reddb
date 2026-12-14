# Partitioning the compact SQL group counter

The control is the compact integer counter at `e1990eee4`. The adaptive candidate at `14525866f` counts the first 8,192 distinct integer keys in the same table, then migrates to 256 partitions. It batches up to 262,144 inputs at a time, observes the shared SQL group limit and releases oversized buffers after skewed batches.

## Results

The adaptive counter reduced median SQL latency in both sweeps at 32,768 groups and above on this workload. Gains ranged from 2.1% to 7.5%. At 16,384 groups the two sweeps disagreed (+9.6% and -0.9%). At 8,192 the candidate still used the streaming table and the two sweeps showed pronounced host variability. The additional heap peak matched the compact counter at every tested cardinality. Sampled working set increased by 8.6 MiB at 32,768 groups and decreased by 10.1 MiB at 131,072 groups.

| Groups | Compact p50 (ms) | Adaptive p50 (ms) | Latency change | Peak additional heap, compact / adaptive (MiB) | Sampled peak RSS, compact / adaptive (MiB) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 70.2 | 69.2 | -1.4% | 0.063 / 0.063 | 232.5 / 233.0 |
| 1,024 | 68.8 | 69.0 | +0.4% | 0.975 / 0.975 | 233.0 / 232.7 |
| 8,192 | 99.1 | 101.0 | +1.9% | 6.252 / 6.252 | 232.9 / 232.7 |
| 16,384 | 79.2 | 78.3 | -1.2% | 12.283 / 12.283 | 238.0 / 237.0 |
| 32,768 | 93.3 | 91.4 | -2.1% | 24.346 / 24.346 | 237.1 / 245.7 |
| 131,072 | 164.0 | 151.7 | -7.5% | 96.721 / 96.721 | 323.5 / 313.4 |
| 262,144 | 236.3 | 223.5 | -5.5% | 193.221 / 193.221 | 417.2 / 407.5 |
| 524,288 | 396.8 | 384.7 | -3.0% | 386.221 / 386.221 | 620.2 / 617.4 |

Forcing partitioning from the first row raised peak additional heap from 0.063 to 4.000 MiB at 64 groups and from 0.975 to 3.815 MiB at 1,024. At 8,192 groups, both strategies peaked at 6.252 MiB. These measurements motivated testing the adaptive switch. Query peak includes construction of every output row, so its scaling with cardinality includes result materialization.

## Workload and measurement

```sql
SELECT user_id, COUNT(*) FROM events GROUP BY user_id;
```

Each workload inserted 524,288 rows through SQL into a fresh embedded RedDB temporary-file database. Every integer key occurred equally often in a deterministic shuffled order. Both binaries used Rust 1.100.1 release optimization on Windows 11 x64 (Ryzen 5 3600). The timer covered the public `execute_query` call through the fully materialized result. Fixture loading, result validation and network transport were outside that interval. The benchmark checked every key and count after every query and verified the disabled result cache recorded no hits.

- **Latency.** Two warmed processes shared logical CPU 4, one runnable during each timed block. Each sweep used three adjacent blocks per cardinality, alternating the first strategy. The controller discarded the first timing after each resume and retained five uninterrupted timings per binary per group count. The second sweep reversed group order and starting strategy. The table pools ten retained timings per binary. Standalone runs showed host-load fluctuations and were excluded from these latency medians.
- **Heap.** A separate pass measured the peak of allocated minus released Rust allocation sizes during the SQL call, relative to entry. The counter was off for latency timings. Heap figures exclude the preloaded table and allocator overhead.
- **Resident memory.** Each pair of fresh processes loaded separate databases, then executed their queries serially on CPU 4. The sampler collected the Windows working set at a requested 1 ms interval and restricted results to the engine-reported query window. Each table entry is the median of two observed peaks. Windows timer resolution and allocator reuse affect RSS, especially in short queries. Per-run baselines, observed peaks and sample counts are in the raw data.

## Reproduction

The [benchmark source](https://github.com/reddb-io/reddb/blob/cc9c32b4c/crates/reddb-server/benches/partition_count_sql.rs) contains the fixture and assertions. To build compatible probes, use that file as `src/main.rs` in a small Cargo package for each engine revision. Add path dependencies on its `crates/reddb-server` and `crates/reddb-types`, aliased to `reddb_server` and `reddb_types` with package names `reddb-io-server` and `reddb-io-types`. Copy the revision's workspace lockfile, set `panic = "abort"` in `[profile.release]` and build with `cargo build --release`.

Run the [paired driver](https://github.com/reddb-io/reddb/blob/cc9c32b4c/scripts/bench-group-count-paired.py) with the compact and adaptive executables as its two arguments. Repeat with `REDDB_BENCH_REVERSE=1`. Run the [working-set driver](https://github.com/reddb-io/reddb/blob/cc9c32b4c/scripts/bench-group-count-working-set.py) with the same two executables and a CSV output path. Both drivers use Python and psutil. The separate forced-partition comparison used the two strategies in experimental revision `87f06ce1c`.

[Raw timings, allocation peaks and sampled working sets](https://github.com/reddb-io/reddb/blob/5686f47a6ac7ba1e947eff63ce1d9322071d0bc0/bench/results/integer-group-count-2026-12-06/partition-samples.csv)
