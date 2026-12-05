# Equality filters over compact native references

RedDB previously reached its general text comparison for two values of the same reference type. That path constructed two owned strings containing the collection and decimal ID for each predicate evaluation. Both operands already carried the collection and a native `u64`. Equality now compares the IDs first and compares collection names only when the IDs match. Mixed types retain their existing comparisons. The patch changes neither ordering nor the file format.

PGRust's Gravity engine can resolve a constant in a byte-ordered dictionary and test dictionary codes during a scan. RedDB's B-tree dictionary shares collection names within one leaf. Its offsets are local to that leaf and the reference ID remains part of the value. The measured change compares the two native components after decoding. A further experiment would resolve a predicate's collection within each leaf and reject an ID or collection mismatch before constructing an owned row. Such an experiment would need to account for per-row vocabulary offsets, inline values and visible overlays. [PGRust dictionary lookup](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/gravity/dict/src/lookup.rs)

## Measurement

The SQL comparison uses the same bounded-cache workload as the original investigation. Each of six cases contains 4,096 distinct references to 32 collections and 16 join probes. A 16-page cache holds 256 KiB. Each process verifies every row, alternates the unindexed equality filter and the join, and times nine executions of each after a warm-up. Six rounds exercise all orders of three readers. The pre-compaction reader (`c6c1ff418`) reads its own encoding. The previous compact reader (`cf03b54ef`) and candidate read fresh copies of identical compact files. The OS file cache is warm. [Original investigation](bounded-native-reads-2026-12-02.md)

Times in milliseconds are medians of process medians. Percentage changes use within-round pairs. Negative changes indicate lower latency. The historical comparison includes all engine and format changes since the pre-compaction release.

The six-case run used 108 fresh processes and 1,944 timed queries. Each query read more bytes than the cache held and evicted more than 16 pages. On identical compact files both readers' median filters read 33 pages with small IDs and 36 with large IDs. The closed files still save 256 KiB and 208 KiB respectively against the pre-compaction format. [SQL samples](../../../bench/results/native-reference-equality-2026-12-02.jsonl)

## Isolated comparison and decode

For large-ID VECTORREF, the median time per equality comparison fell from 446.1 to 3.3 ns. Decoding and dropping a compact native scalar took 120.6 ns before and 119.1 ns after. The benchmark prebuilt 4,096 references, compared each to a typed parameter and checked that exactly one matched per pass. The decode loop used the stored scalar and its row vocabulary. Page lookup, expanding a B-tree cell, MVCC, and SQL execution are outside these two timings. Four pairs of processes alternated launch order. Each process timed nine samples of 64 passes per operation after warm-up. [Isolated samples](../../../bench/results/native-reference-predicate-2026-12-02.json)

## Unindexed equality filter

| Type | IDs | Pre-compaction (ms) | Previous compact (ms) | Candidate compact (ms) | Paired change on identical compact files | Paired change vs pre-compaction | Faster on compact files |
|---|---|---:|---:|---:|---:|---:|---:|
| ROWREF | small | 8.67 | 11.59 | 9.29 | -25.1% | +7.3% | 5/6 |
| ROWREF | large | 9.50 | 13.00 | 9.98 | -25.6% | +5.7% | 5/6 |
| DOCREF | small | 9.42 | 8.41 | 6.58 | -20.9% | -31.5% | 5/6 |
| DOCREF | large | 8.98 | 12.45 | 7.25 | -30.3% | -28.8% | 6/6 |
| VECTORREF | small | 9.79 | 10.32 | 6.44 | -34.6% | -29.8% | 6/6 |
| VECTORREF | large | 9.20 | 10.98 | 10.70 | +3.4% | +23.1% | 3/6 |

## Paged equality join

| Type | IDs | Pre-compaction (ms) | Previous compact (ms) | Candidate compact (ms) | Paired change on identical compact files | Paired change vs pre-compaction | Faster on compact files |
|---|---|---:|---:|---:|---:|---:|---:|
| ROWREF | small | 26.32 | 22.81 | 21.53 | -1.4% | -17.6% | 4/6 |
| ROWREF | large | 28.79 | 21.79 | 23.22 | +12.3% | -17.9% | 2/6 |
| DOCREF | small | 28.79 | 20.83 | 20.51 | 0.0% | -27.5% | 3/6 |
| DOCREF | large | 27.19 | 23.04 | 22.39 | -1.0% | -23.4% | 4/6 |
| VECTORREF | small | 28.29 | 19.65 | 20.43 | +2.5% | -27.9% | 2/6 |
| VECTORREF | large | 28.06 | 20.77 | 20.92 | +2.1% | -22.8% | 2/6 |

## Focused repetitions

The large-ID VECTORREF filter was the original target. The initial six pairs split three to three on identical compact files. A separate run on fresh seeds repeated the full six process orders six times. Median filter times were 12.97 ms with the previous compact reader, 10.26 ms with the candidate, and 10.11 ms before compaction. On identical compact files the candidate won 27 of 36 pairs with a median 22.6% reduction. The middle half of those paired changes ranged from a 44.7% reduction to a 0.4% increase. Against pre-compaction it won 23 of 36 pairs with an 11.7% paired reduction. Individual process timings overlapped. The filter still read 36 pages per query on both compact readers. [Large-ID VECTORREF samples](../../../bench/results/native-reference-vectorref-large-2026-12-02.jsonl)

The six-case run also showed a 12.3% higher paired JOIN time for large ROWREF IDs on identical compact files. A fresh 24-round run measured a 5.2% increase: 27.22 ms before and 29.78 ms after, with the candidate faster in 10 of 24 pairs. The middle half of the paired changes ranged from a 4.7% reduction to a 23.7% increase. Both compact readers read 47 pages per JOIN. The candidate still beat pre-compaction by 23.0% in paired latency. Its unindexed filter improved by 17.6% on the same compact files. The comparison identifies a remaining performance question in the JOIN; it does not establish its cause. [Large-ID ROWREF samples](../../../bench/results/native-reference-rowref-large-2026-12-02.jsonl)

Twelve additional alternating pairs with `RUST_LOG=reddb::runtime::join=trace` confirmed an indexed nested-loop JOIN that materialized 4,096 left rows and 16 right rows. In these traced pairs the median within-pair differences were +0.10 ms for the whole JOIN and -0.02 ms for preparing its inputs. The trace failed to localize the slowdown seen in the untraced runs. The indexed JOIN still creates textual lookup keys when building and probing the right-side index. It uses the new equality path when it checks a candidate pair. Timing key generation separately is a narrower follow-up than changing the dictionary format. [Traced JOIN samples](../../../bench/results/native-reference-join-phases-2026-12-02.json)

## Reproduce

Use the same release build profile on the same machine. Copy the bounded SQL worker and its sibling module to all engine revisions. Copy the isolated predicate example to the two compact revisions. Preserve a copy of each executable after building it. Run each isolated worker four times, alternating which build starts each pair. The first output column is nanoseconds per comparison and the second is nanoseconds per decoded scalar.

```sh
cargo build --locked --release -p reddb-io-server --example native_join_reopen
cargo build --locked --release -p reddb-io-server --example native_reference_predicate
python bench/query/bounded_native_reads.py LEGACY_READER PREVIOUS_READER results.jsonl --candidate CANDIDATE_READER
python bench/query/bounded_native_reads.py LEGACY_READER PREVIOUS_READER vectorref.jsonl --candidate CANDIDATE_READER --case VECTORREF-large --cycles 6
python bench/query/bounded_native_reads.py LEGACY_READER PREVIOUS_READER rowref.jsonl --candidate CANDIDATE_READER --case ROWREF-large --cycles 4
```
