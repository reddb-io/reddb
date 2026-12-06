# Native lookup keys for the large-ID ROWREF join

The indexed nested-loop join can build and probe its right-hand hash index with a borrowed collection name and an exact unsigned 64-bit ID. Direct column lookup checks the qualified field before a bare field eligible in that table context. Mixed or unresolved values switch the index to its general representation. Existing buckets retain their duplicate positions, and candidate pairs still pass through SQL equality before the executor emits rows.

## SQL comparison

Three optimized readers opened fresh copies of the same compact files. The first reader is the compact engine before the filter change (`cf03b54ef`). The second includes the faster filter and still uses text keys for the join (`aaf9a48e3`). The third includes the native join key (`535f72c89`). In the raw data these appear under the reader labels `legacy`, `current` and `candidate`, respectively. All seeds for the paired latency measurements came from the second reader's writer.

Each process verified all 4,096 typed rows and every query result, including all 16 matching join rows. The 32 collection names recur across the fixture. Small IDs start at one and large IDs descend from the unsigned maximum. Each process ran a warm-up followed by nine join and nine unindexed filter samples in alternating order. The 256 KiB RedDB cache holds 16 pages. The Windows file cache was warm.

The primary experiment used 36 rounds on large-ID ROWREF. A separate six-round matrix used a fresh seed for each of six reference type and ID combinations. All six reader orders occurred equally often. Absolute times are medians of per-process medians in milliseconds. Changes are medians of within-round ratios and can differ from ratios of the displayed times.

## Large-ID ROWREF results

| SQL operation | Before the filter change (ms) | Faster filter, text join key (ms) | Faster filter, native join key (ms) | Native vs text key, paired | Native vs before filter, paired |
|---|---:|---:|---:|---:|---:|
| Indexed equality JOIN | 25.32 | 27.25 | 23.18 | −11.2% | −9.4% |
| Unindexed equality filter | 14.30 | 12.33 | 10.81 | −7.3% | −24.1% |

The native JOIN beat the text-key reader in 26 of 36 pairs and the pre-filter compact reader in 24 of 36. The median improvement exceeded the previously observed 5.2% slowdown. In this run the text-key penalty over the pre-filter reader was 1.2% on paired data. The native reader retained the filter improvement in 30 of 36 pairs against the pre-filter reader. Its filter took less time than the filter-only build in 20 of 36 pairs. Filter code is identical in those two builds. All three readers read a median 44 pages per JOIN and 36 per filter. [Primary samples](../../../bench/results/rowref-join-native-keys-2026-12-03/focus.jsonl)

## Independent query matrix

The independent six-round matrix also measured a lower large-ID ROWREF JOIN time on the native key than on the text-key reader (−9.7% paired). Against the pre-filter reader this smaller run measured +5.9%. Its medians were 29.46 ms native and 29.20 ms pre-filter. The speedup over the text-key implementation reproduced in both runs; comparisons to the older pre-filter build showed greater variation. All six unindexed filter cases had lower paired median latency than the pre-filter reader. [Matrix samples](../../../bench/results/rowref-join-native-keys-2026-12-03/matrix.jsonl)

## VECTORREF filter control

In a separate 24-round control for the original large-ID VECTORREF filter, the pre-filter, filter-only and native-JOIN process medians were 22.64, 18.02 and 17.98 ms. Against the pre-filter reader the candidate won 20/24 pairs (−23.4% paired). Against the filter-only reader it won 11/24 (+5.7% paired). Both compact readers with the filter optimization produced similar absolute medians and overlapping timings. Every operation transferred more than 16 pages' worth of bytes. One filter-only sample had 13 evictions while transferring 34 pages' worth. All samples were included. [Filter control](../../../bench/results/rowref-join-native-keys-2026-12-03/filter-control.jsonl)

## Isolated key construction

The isolated cost was 550.4 ns per formatted key, compared with 1.3 ns for the borrowed native pair. Each process alternated the timing order across ten post-warm-up samples of 64 passes over the 4,096 values. The reported figure is the median of four process medians. At 16 build keys plus 4,096 probe keys, this scales to roughly 2.26 ms of key conversion per JOIN on this fixture. That is an extrapolation from the microbenchmark. End-to-end timings include field resolution, hashing, candidate verification, SQL materialization and I/O. [Key construction samples](../../../bench/results/rowref-join-native-keys-2026-12-03/keys.json)

## Files written by each release

Each writer prepared, checkpointed and closed its own 4,096-row ROWREF database. Each database was reopened and all typed rows, JOIN results and filter results were checked. The pre-compaction writer (`c6c1ff418`) produced a 3,817,472-byte database in both ID ranges. The filter-only and native-JOIN writers both produced 3,604,480 bytes with large IDs (208 KiB saved) and 3,555,328 bytes with small IDs (256 KiB saved). The WAL sidecar was eight bytes in all six cases. Both compact writers produced 37 dictionary-bearing leaves with large IDs and 34 with small IDs. [Closed file and leaf counts](../../../bench/results/rowref-join-native-keys-2026-12-03/sizes.json)

## Reproduce the measurements

Build the same bounded SQL worker in release mode at all three revisions. Run the native key microbenchmark in four separate release processes. It reports nanoseconds per key, including dropping temporary text. Hashing, field lookup and page reads are outside this isolated timing.

```sh
cargo build --locked --release -p reddb-io-server --example native_join_reopen --example native_reference_join_key
python bench/query/bounded_native_reads.py BEFORE_FILTER FILTER_ONLY focus.jsonl --candidate NATIVE_JOIN --same-compact-file --case ROWREF-large --cycles 6
python bench/query/bounded_native_reads.py BEFORE_FILTER FILTER_ONLY matrix.jsonl --candidate NATIVE_JOIN --same-compact-file
python bench/query/bounded_native_reads.py BEFORE_FILTER FILTER_ONLY filter-control.jsonl --candidate NATIVE_JOIN --same-compact-file --case VECTORREF-large --cycles 4
cargo test --locked -p reddb-io-server --test native_rowref_join
```
