# Indexed joins on native VECTORREF and DOCREF keys

The [three-reader follow-up](rowref-split-join-keys-2026-12-03.md) evaluates the revision that restores the original tuple index for ROWREF.

DOCREF joins took 7.9% less time on small IDs and 10.3% less on large IDs in the paired comparison. VECTORREF joins took 10.7% and 7.6% less time, respectively, with wider sampling uncertainty. Both readers retained the existing compact file sizes.

The baseline is `9a8c50af1`, which already had native ROWREF joins and optimized reference filters. For VECTORREF and DOCREF it still constructed textual lookup keys. The candidate builds and probes its right-hand index with a borrowed collection name and a full-width unsigned ID. ROWREF and VECTORREF share a key class because both previously used the same colon spelling. DOCREF has a distinct class corresponding to its hash-sign spelling. If a general operand is encountered, converting the native buckets back to the appropriate textual keys preserves duplicates and mixed-type comparisons.

## Experiment

Both release readers used the same Rust toolchain and build profile. Each case contained 4,096 distinct references, 32 recurring collection names and 16 matching join probes. Small IDs run from 1 to 4,096. Large IDs descend from the unsigned 64-bit maximum. Both readers opened fresh copies of the same closed compact file for each case. The 256 KiB database page cache held 16 pages of 16 KiB each. The Windows file cache was warm.

For each of the four cases, 32 paired rounds alternated reader order and shuffled case order. Each process verified all 4,096 typed rows and checked every JOIN and unindexed equality filter result. One warm-up per query preceded nine timed repetitions. The tables summarize milliseconds as the median of process medians. Percentage changes use the median of within-round candidate/baseline ratios. A negative change indicates lower latency. Opening the database and checking results fall outside the timers. [SQL samples](../../../bench/results/vector-doc-native-join-keys-2026-12-03/paired.jsonl)

## Closed files and allocated bytes

Each of three writers independently prepared, checkpointed and closed the four cases. Each reader subsequently verified its own rows. Both compact writers produced the same file lengths and NTFS allocations in all four cases. The pre-compaction writer allocated 3,817,472 bytes for the database. Both compact writers allocated 3,555,328 bytes with small IDs (256 KiB saved) and 3,604,480 bytes with large IDs (208 KiB saved). The WAL was eight bytes long and allocated 4,096 bytes in every case. Allocation was read from the Windows file handle via `GetFileInformationByHandleEx(FileStandardInfo)`. The closed database lengths matched their allocation sizes. The two compact writers used 34 dictionary-bearing leaves with small IDs and 37 with large IDs. The pre-compaction files had none. [Size measurements](../../../bench/results/vector-doc-native-join-keys-2026-12-03/sizes.json)

## JOIN latency

| Type | IDs | Text-key reader (ms) | Native-key reader (ms) | Paired change | 95% interval | Native reader faster | Read volume, baseline / candidate (16 KiB pages) |
|---|---|---:|---:|---:|---:|---:|---:|
| VECTORREF | small | 34.30 | 29.78 | -10.7% | -16.4% to +0.2% | 22/32 | 41 / 41 |
| VECTORREF | large | 30.07 | 29.07 | -7.6% | -14.8% to +2.5% | 21/32 | 44 / 44 |
| DOCREF | small | 33.49 | 26.93 | -7.9% | -24.6% to -3.0% | 24/32 | 44 / 44 |
| DOCREF | large | 34.49 | 29.87 | -10.3% | -16.2% to -4.0% | 23/32 | 45 / 45 |

The intervals use a two-sided, distribution-free sign test for the median paired change, per case. Both DOCREF intervals favor the candidate. Both VECTORREF intervals include zero. Read volume is the median Windows process read-transfer count in page equivalents and includes reads served from the OS cache.

### Time after loading the inputs

Eight additional pairs per case used `RUST_LOG=reddb::runtime::join=trace` on copies of the same fixtures. Every JOIN chose `IndexedNestedLoop` with 4,096 left and 16 right rows. For each of the nine timed queries we subtracted the executor's input preparation time from total SQL latency. The remainder includes index construction, probing, result handling and other query overhead. These instrumented samples are separate from the end-to-end measurements above. [Trace samples](../../../bench/results/vector-doc-native-join-keys-2026-12-03/phases.json)

| Type | IDs | Baseline remainder (ms) | Candidate remainder (ms) | Paired change | Native reader faster |
|---|---|---:|---:|---:|---:|
| VECTORREF | small | 13.22 | 11.27 | -9.1% | 5/8 |
| VECTORREF | large | 11.01 | 9.72 | -13.3% | 7/8 |
| DOCREF | small | 13.04 | 10.64 | -16.7% | 6/8 |
| DOCREF | large | 13.03 | 10.29 | -17.7% | 8/8 |

## Unindexed filter control

| Type | IDs | Text-key reader (ms) | Native-key reader (ms) | Paired change | Native reader faster | Read volume, baseline / candidate (16 KiB pages) |
|---|---|---:|---:|---:|---:|---:|
| VECTORREF | small | 9.61 | 8.98 | -1.4% | 18/32 | 33 / 33 |
| VECTORREF | large | 9.58 | 9.33 | -4.5% | 19/32 | 36 / 36 |
| DOCREF | small | 9.71 | 9.06 | -0.8% | 17/32 | 33 / 33 |
| DOCREF | large | 9.76 | 9.42 | -3.3% | 18/32 | 36 / 36 |

All four filter intervals included zero. The executor change only affects indexed joins.

## Existing ROWREF path

The baseline already indexed ROWREF with a borrowed name and an unsigned ID. In an initial control of 24 pairs, the candidate took 5.6% longer. A second block of 24 pairs with a freshly prepared fixture found the candidate 2.0% faster. Across all 48 pairs the baseline and candidate medians were 33.35 and 33.79 ms. The candidate won 22/48 pairs and its median paired latency was 1.6% higher. The 95% interval ranged from 4.9% faster to 11.7% slower. This control leaves a possible regression in the previously optimized path. [Initial control](../../../bench/results/vector-doc-native-join-keys-2026-12-03/rowref.jsonl) and [repeat](../../../bench/results/vector-doc-native-join-keys-2026-12-03/rowref-repeat.jsonl)

## Reproduction

Use `cargo build --release --locked -p reddb-io-server --example native_join_reopen` at both revisions and preserve a copy of each executable. For the file-size comparison, independently prepare and close fixtures with each writer, measure the database and sidecar lengths, and verify the fixtures with the worker's `measure` action. The historical pre-compaction release is `c6c1ff418` and needs the same benchmark worker copied into its source tree.

```sh
python bench/query/bounded_native_reads.py BASELINE CANDIDATE samples.jsonl --same-compact-file --cycles 16 --case VECTORREF-small --case VECTORREF-large --case DOCREF-small --case DOCREF-large
```
