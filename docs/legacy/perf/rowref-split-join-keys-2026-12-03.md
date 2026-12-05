# Restoring the original large-ID ROWREF join path

Large-ID ROWREF met the 5.2% non-regression criterion. The paired median change was +0.07%, with a one-sided 95% upper bound of +1.57%. Compared with the original text keys, the split reader reduced median paired JOIN latency for VECTORREF and DOCREF by 7.3% to 9.4%. The two-sided intervals for all four gains excluded zero. All four comparisons against the first PR included zero. All three compact writers produced the same closed file sizes and NTFS allocations.

The original reader at `9a8c50af1` uses a tuple for ROWREF and text for VECTORREF and DOCREF. The first PR implementation at `91560e70e` uses a tagged reference key for all three. The split reader at `20daddf6c` selects the tuple index when the first right-hand key is ROWREF, keeping tagged native keys for VECTORREF and DOCREF. Mixed or unresolved operands can still transition to the general index.

## End-to-end indexed join

Each process executed one warm-up and nine timed joins interleaved with the same number of unindexed equality filters. Each triplet ran all three readers on disposable copies of the same compact file. Every block of six rounds exercised all six reader orders. All five cases ran 36 triplets. A separately prepared fixture added 60 triplets to the large-ID ROWREF control. Every timed and warm-up query checked its returned values. Each process also verified all 4,096 typed rows after reopening.

All three optimized builds used Rust 1.100.0. The 4,096-row table contained 32 recurring collection names, and the probe table contained 16 matching keys. Small IDs were 1 through 4,096. Large IDs descended from the maximum unsigned 64-bit value. The engine cache held sixteen 16 KiB pages and the Windows file cache was warm. On the shared Ryzen 5 3600 host, all readers inherited Windows affinity mask `0x550` and ran at the same above-normal priority. The measurements cover SQL latency in a single session.

Times are medians of process medians. Percentage changes use the median of within-triplet ratios with the indicated reader as denominator. Negative percentages mean lower latency. Intervals for changes are exact distribution-free sign intervals for the median, per case. The ROWREF non-regression criterion set before timing was a one-sided 95% upper bound below +5.2% relative to the original tuple reader.

| Type | IDs | Triplets | Original (ms) | First PR (ms) | Split (ms) | Split vs original (95% interval) | Split vs first PR (95% interval) |
|---|---|---:|---:|---:|---:|---:|---:|
| ROWREF | large | 96 | 27.32 | 27.32 | 27.24 | +0.1% (-0.9% to +1.8%) | -0.1% (-1.5% to +1.3%) |
| VECTORREF | small | 36 | 21.68 | 19.86 | 19.53 | -8.4% (-10.6% to -5.5%) | -0.9% (-3.3% to +0.3%) |
| VECTORREF | large | 36 | 22.59 | 19.44 | 20.03 | -9.4% (-11.8% to -7.8%) | +0.5% (-1.0% to +3.1%) |
| DOCREF | small | 36 | 23.42 | 20.83 | 20.74 | -7.3% (-9.7% to -5.2%) | +1.4% (-0.9% to +3.9%) |
| DOCREF | large | 36 | 21.45 | 20.06 | 19.78 | -8.8% (-10.1% to -6.9%) | +0.8% (-2.5% to +3.1%) |

The split reader was faster than the original ROWREF reader in 47 of 96 triplets.

## Filter and disk controls

| Type | IDs | Unindexed filter, split vs original (95% interval) | Pre-compact DB bytes | Original / first PR / split DB bytes (each) | DB bytes saved |
|---|---|---:|---:|---:|---:|
| ROWREF | large | +0.9% (-0.7% to +2.2%) | 3,817,472 | 3,604,480 | 212,992 |
| VECTORREF | small | -1.9% (-33.8% to +1.6%) | 3,817,472 | 3,555,328 | 262,144 |
| VECTORREF | large | +2.2% (-0.1% to +11.6%) | 3,817,472 | 3,604,480 | 212,992 |
| DOCREF | small | +0.9% (-1.9% to +12.8%) | 3,817,472 | 3,555,328 | 262,144 |
| DOCREF | large | +1.3% (-1.6% to +5.1%) | 3,817,472 | 3,604,480 | 212,992 |

Each of four writers independently prepared, checkpointed, closed and reopened all five fixtures. The file-handle allocation measurement used NTFS `FileStandardInfo`. All 20 WAL files were eight bytes long and occupied 4,096 bytes each.

## Reproduction and evidence

Use the three release readers with the same benchmark worker. Run `bench/query/bounded_native_reads.py ORIGINAL FIRST_PR all.jsonl --candidate SPLIT --same-compact-file --cycles 6` with a repeated `--case` for each of the five cases above. For the second block run the same command with `--case ROWREF-large --cycles 10`. On Windows, set the launcher affinity to `0x550` and launch all worker subprocesses with `ABOVE_NORMAL_PRIORITY_CLASS` to repeat the scheduling conditions. The raw records label the original reader `legacy`, the first PR reader `current`, and the split reader `candidate`.

[Five-case samples](../../../bench/results/vector-doc-native-join-keys-2026-12-03/rowref-split/split-all.jsonl.gz) · [Additional ROWREF samples](../../../bench/results/vector-doc-native-join-keys-2026-12-03/rowref-split/split-row.jsonl.gz) · [Paired statistics](../../../bench/results/vector-doc-native-join-keys-2026-12-03/rowref-split/split-stats.json) · [Closed file measurements](../../../bench/results/vector-doc-native-join-keys-2026-12-03/rowref-split/split-sizes.json)
