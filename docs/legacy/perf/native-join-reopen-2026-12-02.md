# Paged joins and embedded reopen with compact references

The focused comparison used two release readers on copies of the same closed compact database. The paged equality join took less time in 62 of 72 paired trials. Embedded reopen took less time in 40 of 72.

Each fixture contains 4,096 distinct references to 32 collection names. Small IDs start at one. Large IDs start at the unsigned 64-bit maximum and descend. A paged fixture also contains a 16-row probe table. Each fresh process opens the database for writing, scans and verifies all 4,096 typed values and, for paged files, checks every join result. The join timing excludes one warm-up query and uses the median of the next nine. Both builds also wrote and reopened their own files. The complete files and sidecars matched in length in all 12 configurations.

## Identical compact files

Times are medians in milliseconds across 12 processes per build and case. The change column is the median of the 12 paired latency ratios. The order of the two builds alternates across rounds. Fixture order is shuffled with a recorded seed per round. Copying the fixture warms the OS file cache. File creation, copying, correctness checks and shutdown are outside the indicated timings.

| Reference | IDs | Paged join before | After | Paired change | Embedded open before | After | Paired change |
|---|---|---:|---:|---:|---:|---:|---:|
| ROWREF | small | 16.90 | 15.63 | −7.9% | 43.53 | 46.71 | +0.5% |
| ROWREF | large | 18.51 | 16.10 | −13.3% | 45.03 | 44.24 | −2.1% |
| VECTORREF | small | 16.93 | 15.65 | −7.6% | 45.40 | 43.21 | −7.1% |
| VECTORREF | large | 17.27 | 15.31 | −10.6% | 42.44 | 43.12 | −6.1% |
| DOCREF | small | 17.29 | 15.51 | −9.8% | 48.00 | 49.16 | +4.7% |
| DOCREF | large | 17.95 | 15.97 | −8.8% | 45.53 | 47.76 | +11.6% |

Taking the median of the six case-level paired changes gives **−9.3% for paged joins** and **−0.8% for embedded reopen**. A descriptive 95% bootstrap interval resampling whole rounds spans −12.5% to −7.7% for joins and −7.5% to +7.8% for reopen. These intervals describe this machine and workload. Including the first full scan, median time to open and read the embedded table was 109.20 ms before and 108.46 ms after across the 72 trials per version.

The separate ARRAY control used the same alternating, identical-file protocol. For small integers, median open times were 51.47 and 52.51 ms, with a paired median change of −8.7% and 7 of 12 pairs faster. For large integers the medians were 61.37 and 53.89 ms, with a paired change of −18.2% and 10 of 12 faster. Both files retained exactly their compact lengths. The three fresh-file ARRAY controls below had a particularly wide spread, including a 352 ms open. They do not establish a consistent penalty for ARRAY. [Paired ARRAY trials](../../../bench/results/native-join-reopen-2026-12-02/arrays-paired.json)

## Where the time went

On disk, a paged reference carries an offset into the same leaf and a repeated snapshot reference carries a collection-local slot. The readers address these entries directly. SQL compares decoded reference values.

An additional startup diagnostic confirmed that all six paged SQL fixtures had restored the items table into resident segments. Warm queries in this profile compare the in-memory records. The test does not measure a join with explicitly bounded disk residency. [Storage diagnostics](../../../bench/results/native-join-reopen-2026-12-02/startup.json)

The query executed an indexed nested-loop join. It materialized both inputs, including all 4,096 rows of the large table. In separate trace-enabled runs, preparing the two inputs took a median 38% of the whole query time. Row materialization now shares the table name already owned by the entity and avoids replacing an identical collection field. The storage-backed window scan also borrows ordinary entities during time-series hydration. The measurements cover the changes together.

The embedded reader resolves a snapshot's collection manager once per collection. It decodes the table name directly into its shared string, uses the validated catalog to initialize TTLs and hypertables, and applies the maximum recovered transaction ID after visiting the required versions. In one trace-enabled open per case, median snapshot decoding and resident reconstruction went from 17.27 to 14.78 ms. Reading and validating the container took 0.19 and 0.18 ms, respectively. WAL replay on these checkpointed files took less than 0.01 ms. Runtime startup after recovery, including boot configuration and its durable writes, is part of the end-to-end open measurement.

## Original workload against the pre-compaction release

The original benchmark creates a new database for each sample, checkpoints it, closes and reopens it in the same process, and measures five joins with a newly inserted probe table. The six reference rounds use all six permutations of the build order. Three separate embedded ARRAY control rounds rotate each build through first, middle and last position. An independent compilation was active on this machine during the later historical rounds, so interpret these results as a cross-check against the identical-file trials. The legacy and compact executables are the saved releases from the first study. The candidate runs the same test with the current changes. The file lengths below are measured before adding the probe table.

| Operation | Type | IDs | Legacy ms | Compact ms | Adjusted ms | Legacy bytes | Compact and adjusted bytes |
|---|---|---|---:|---:|---:|---:|---:|
| Paged join | ROWREF | small | 22.96 | 20.61 | 16.80 | 3,702,784 | 3,178,496 |
| Paged join | ROWREF | large | 17.55 | 23.86 | 16.03 | 3,702,784 | 3,276,800 |
| Paged join | VECTORREF | small | 18.16 | 18.59 | 17.35 | 3,702,784 | 3,178,496 |
| Paged join | VECTORREF | large | 19.13 | 18.42 | 17.00 | 3,702,784 | 3,276,800 |
| Paged join | DOCREF | small | 20.26 | 22.28 | 20.43 | 3,702,784 | 3,178,496 |
| Paged join | DOCREF | large | 17.95 | 21.30 | 15.31 | 3,702,784 | 3,276,800 |
| Embedded open | ROWREF | small | 38.51 | 39.94 | 28.94 | 875,620 | 700,261 |
| Embedded open | ROWREF | large | 42.38 | 39.39 | 35.38 | 875,620 | 708,580 |
| Embedded open | VECTORREF | small | 35.29 | 35.83 | 37.56 | 875,632 | 700,273 |
| Embedded open | VECTORREF | large | 42.08 | 43.90 | 32.10 | 875,632 | 708,592 |
| Embedded open | DOCREF | small | 34.51 | 44.02 | 39.15 | 875,620 | 700,261 |
| Embedded open | DOCREF | large | 37.95 | 39.10 | 38.06 | 875,620 | 708,580 |
| Embedded open | ARRAY | small | 109.96 | 35.04 | 51.23 | 863,328 | 769,120 |
| Embedded open | ARRAY | large | 74.94 | 31.78 | 49.83 | 863,328 | 842,848 |

Across the six reference cases, the median paired change from the legacy release to the first compact release was +5.9% for paged joins and +1.5% for embedded reopen. The adjusted build improved on that compact release by 13.8% and 8.8%, respectively. Against the legacy release, the adjusted medians were 11.8% and 4.1% faster. Embedded reopen shows different results in the fresh-process comparison above. Its end-to-end speedup depends on how the database is reopened.

The original runner takes the declared column type, 32 collection names and the ID range from environment variables. The documented baseline for the pre-compaction native format is `c6c1ff418`. [Original benchmark and reproduction](compact-native-storage-2026-12-02.md) Ãƒâ€šÃ‚Â· [Reference measurements](../../../bench/results/native-join-reopen-2026-12-02/historical.json) Ãƒâ€šÃ‚Â· [Embedded ARRAY measurements](../../../bench/results/native-join-reopen-2026-12-02/arrays.json)

## Reproduction

Tests used Windows 11, a Ryzen 5 3600, 32 GiB of RAM and Rust 1.100.0. Build the same example against compact baseline `1c290c1b5` and candidate `243330ad6`. Copy the example source into the baseline checkout before building. Keep each resulting executable separately.

```sh
cargo build --release -p reddb-io-server --example native_join_reopen
python bench/query/native_join_reopen.py BEFORE_EXE AFTER_EXE focused.json --rounds 12
python bench/query/native_join_reopen.py BEFORE_EXE AFTER_EXE arrays-paired.json --embedded-arrays --rounds 12
```

The raw data includes timings, file lengths, execution order and the separate phase diagnostics. [Focused trials](../../../bench/results/native-join-reopen-2026-12-02/focused.json)
