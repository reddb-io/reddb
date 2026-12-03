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

Taking the median of the six case-level paired changes gives **−9.3% for paged joins** and **−0.8% for embedded reopen**. A descriptive 95% bootstrap interval resampling whole rounds spans −12.5% to −7.7% for joins and −7.5% to +7.8% for reopen. These intervals describe this machine and workload.

## Where the time went

The query executed an indexed nested-loop join. It materialized both inputs, including all 4,096 rows of the large table. In separate trace-enabled runs, preparing the two inputs took a median 38% of the whole query time. Row materialization now shares the table name already owned by the entity and avoids replacing an identical collection field. The storage-backed window scan also borrows ordinary entities during time-series hydration. The measurements cover the changes together.

The embedded reader resolves a snapshot's collection manager once per collection. It decodes the table name directly into its shared string, uses the validated catalog to initialize TTLs and hypertables, and applies the maximum recovered transaction ID after visiting the required versions. In one trace-enabled open per case, median snapshot decoding and resident reconstruction went from 17.27 to 14.78 ms. Reading and validating the container took 0.19 and 0.18 ms, respectively. WAL replay on these checkpointed files took less than 0.01 ms. Runtime startup after recovery, including boot configuration and its durable writes, is part of the end-to-end open measurement.

## Reproduction

Tests used Windows 11, a Ryzen 5 3600, 32 GiB of RAM and Rust 1.100.0. Build the same example against compact baseline `1c290c1b5` and candidate `243330ad6`. Copy the example source into the baseline checkout before building. Keep each resulting executable separately.

```sh
cargo build --release -p reddb-io-server --example native_join_reopen
python bench/query/native_join_reopen.py BEFORE_EXE AFTER_EXE focused.json --rounds 12
```

The raw data includes timings, file lengths, execution order and the separate phase diagnostics. [Focused trials](../../bench/results/native-join-reopen-2026-12-02/focused.json)
