# Reading compact references with a 16-page cache

The compact release read fewer pages and completed the paged join faster in all six reference and ID combinations. Unindexed equality filters used fewer pages in every case, but the compact release took longer in five of six cases. Across the 36 paired filter trials, it was faster in 11. The largest median time increase was 52% for large VECTORREF IDs. On the same current engine, switching from old to compact files increased that case by 29%. The benchmark cannot attribute that difference to a particular decoder or SQL operator. [Raw samples](../../../bench/results/bounded-native-reads-2026-12-02.jsonl)

Each closed database contains 4,096 distinct references across 32 recurring collection names and a separate table of 16 matching probes. Small IDs run from 1 through 4,096. Large IDs descend from the unsigned 64-bit maximum. Both writers checkpointed the databases using standalone, disk-backed storage. Each reader opened a fresh writable copy with a 1 MiB engine memory budget. The observed page cache held 16 pages of 16 KiB (256 KiB). Both tables reported disk backing.

The old release is `c6c1ff418`, before native reference compaction. The current release is `cf03b54ef`. Each release read files created by its own writer. The current reader also read copies of the old writer's files to isolate the effect of changing the stored representation. The old files contained zero dictionary-bearing leaves. The new files contained 34 with small IDs and 37 with large IDs. Those counts were verified again after every measured process closed.

## File size

All three types produced the same sizes for each ID range. The closed database file shrank from 3,817,472 to 3,555,328 bytes with small IDs (256 KiB, 6.9%) and to 3,604,480 bytes with large IDs (208 KiB, 5.6%). Each seed had an additional eight bytes in sidecars. These are whole-file measurements against the previous native encoding.

## Measurement

The workers used optimized Rust 1.100.0 builds on Windows with a Ryzen 5 3600. Every process first verified all 4,096 typed values. It ran one warm-up per query and nine timed repetitions of each, alternating query order. The join checked all 16 expected references. The unindexed filter bound a different reference in each iteration and checked its single result. Six rounds used all six orderings of the three reader/file combinations for each case. Query time includes SQL execution and result materialization. Opening the database and checking results fall outside the timer.

The time and read columns use the median of the six process medians. Percentage changes use the median of six within-round latency ratios. Read volume comes from the Windows process read-transfer counter around each query, expressed in units of 16 KiB. The raw measurements also include actual RedDB page evictions. The OS file cache was warm. Physical SSD traffic and cold-start latency were outside this measurement.

## Paged equality join

| Type | IDs | Old reader, old file (ms) | Current reader, old file (ms) | Current reader, compact file (ms) | Paired change from old release | Paired change from file format in current reader | Pages read, old release to current compact |
|---|---|---:|---:|---:|---:|---:|---:|
| ROWREF | small | 26.35 | 21.44 | 19.71 | -26.9% | -2.3% | 56 to 43 |
| ROWREF | large | 29.50 | 26.08 | 21.90 | -21.7% | -15.8% | 57 to 47 |
| DOCREF | small | 31.62 | 22.22 | 28.10 | -14.9% | +22.0% | 56 to 42 |
| DOCREF | large | 31.78 | 23.96 | 22.78 | -26.3% | -4.5% | 59.5 to 46.5 |
| VECTORREF | small | 29.05 | 24.10 | 21.36 | -26.9% | -8.8% | 59 to 41.5 |
| VECTORREF | large | 26.82 | 20.81 | 22.04 | -20.9% | +6.6% | 55 to 46 |

The compact release was faster than the old release in 32 of 36 paired processes.

## Equality filter without an index

| Type | IDs | Old reader, old file (ms) | Current reader, old file (ms) | Current reader, compact file (ms) | Paired change from old release | Paired change from file format in current reader | Pages read, old release to current compact |
|---|---|---:|---:|---:|---:|---:|---:|
| ROWREF | small | 8.81 | 13.21 | 9.13 | -6.6% | -18.1% | 50 to 33 |
| ROWREF | large | 9.29 | 13.12 | 13.45 | +37.8% | +13.4% | 49 to 36 |
| DOCREF | small | 10.56 | 13.77 | 13.77 | +39.5% | +1.3% | 49 to 33 |
| DOCREF | large | 10.60 | 10.62 | 12.84 | +30.9% | +26.4% | 49 to 36 |
| VECTORREF | small | 9.24 | 11.87 | 13.57 | +45.1% | +11.9% | 49 to 33 |
| VECTORREF | large | 8.82 | 9.00 | 13.26 | +52.0% | +29.4% | 49 to 36 |

The compact release was faster than the old release in 11 of 36 paired processes.

All 1,944 timed queries read more than the cache capacity and evicted more than 16 pages. The measurements show a repeatable reduction in bytes read. Individual latency ratios varied substantially between processes. For example, across the six pairs for the large VECTORREF filter, the change from the old release ranged from a 10% speedup to a 151% slowdown. The table percentages summarize paired comparisons and can differ from the ratios of the displayed medians.

## Reproduce

Copy `crates/reddb-server/examples/native_join_reopen.rs` and its sibling directory `native_join_reopen` from this benchmark into each engine revision before building. Keep a copy of each resulting executable. Run both on the same machine. Windows supplies the process read-transfer counter. Other systems still record query latency, cache misses and evictions.

```sh
cargo build --locked --release -p reddb-io-server --example native_join_reopen
python bench/query/bounded_native_reads.py LEGACY_EXE CURRENT_EXE bounded.jsonl
```
