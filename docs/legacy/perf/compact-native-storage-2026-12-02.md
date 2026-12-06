# Compact native values on disk

The comparison uses SQL to create fresh RedDB files, insert 4,096 rows, checkpoint, close and reopen. The baseline is `c6c1ff418`. Both builds use Rust 1.100.0 and the release profile on the same Windows 11 machine with a Ryzen 5 3600 and 32 GiB of RAM.

With 32 recurring names, all three reference types saved 512 KiB per paged file with small IDs and 416 KiB with large IDs over the previous native format. Switching a TEXT column to a compact native reference saved 12.6% and 16.0%, respectively. Arrays saved 3.0% against compact JSON for small integers and 15.1% near the signed maximum.

With 4,096 different names and large IDs, the paged DOCREF file tied the previous native format. In the default embedded profile, the high-cardinality DOCREF file grew by 1.9% for small IDs and 1.4% for large IDs against the previous native format. Both files were smaller than their TEXT controls. The small-ID snapshot payload shrank even as the complete embedded container grew.

Across the six repeated-name reference workloads, the median change in paged latency was +1.3% for a warm scan, −0.2% for a filter and +7.1% for a join. The corresponding embedded changes were −2.6%, +0.9% and +0.5%. Reopening the embedded runtime took 14.2% longer by the same measure. For the physical tree the primary deletion/rebalance batch took 54.89 ms before and 56.79 ms after. In a separate seven-run check it took 64.00 ms and 62.07 ms. These are warm-cache, single-machine measurements.

## Workload and interpretation

- Each reference stores a 27-byte collection name and an unsigned ID. Small IDs run from 1 to 4,096. Large IDs descend from `u64::MAX`. The main workload cycles through 32 collections. Additional DOCREF cases use one name for the entire table or a distinct name for each row.
- Each array contains three signed integers. Small values cycle through 0 to 63. Large values descend from `i64::MAX`. The equality filter for small arrays returns 64 rows. All other filters return one row.
- The TEXT controls use the same column and row count, with a reference spelled `collection#id` and an integer array spelled as compact JSON without spaces.
- File size is the length of the complete closed `.rdb` after the first checkpoint, including engine and catalog overhead. The benchmark also records the sidecar WAL length. For the embedded profile it separately records the snapshot payload length inside the container.
- A fresh runtime verifies every stored value. Each sample includes nine full SQL scans, nine parameterized equality filters and, for references, five joins against a 16-row probe table. The OS file cache is warm. The SQL timings include materializing results and can benefit from the runtime's resident data.
- A separate tree test times 4,096 shuffled physical point lookups and a sequence of 3,276 deletions with rebalancing. It uses legacy and compact records in the same engine. It counts the pages released and checks every key after synchronizing and reopening. This isolates physical lookup and rebalance costs from SQL planning and checkpoint I/O.

## Storage behavior

The paged writer places eligible short vocabularies and their references in one leaf. A lookup resolves an offset within the page it already read. A split or merge interns the surviving names in the destination. Logical WAL records are self-contained. The default embedded checkpoint interns the first 256 distinct short vocabularies per collection and publishes the dictionary and rows in the same snapshot. Longer vocabularies stay in the portable record.

Reference IDs use variable width below `2^49` and eight bytes from that point through `u64::MAX`. For homogeneous integer arrays the writer compares the byte cost of fixed-width integers, variable-width integers and individually tagged elements. Mixed arrays retain their element types.

SQL can still return collection names and IDs after reopening the file. The regression suite checks the two published paged superblocks and recovery after a process exits with committed, rolled-back and unfinished writes. It also checks slot exhaustion and isolation between embedded checkpoint dictionaries. Older binaries require a pre-upgrade copy once the compact format is published.

## Results

The file tables use whole-file byte counts. Savings are relative to the previous native codec. A negative saving means the new file grew. The TEXT columns use the candidate engine.

### Paged server file

| Type | Names | Range | Previous native (B) | Compact native (B) | TEXT (B) | Native saving |
|---|---:|---|---:|---:|---:|---:|
| ROWREF | 32 | small | 3,702,784 | 3,178,496 | 3,637,248 | 14.2% |
| ROWREF | 32 | large | 3,702,784 | 3,276,800 | 3,899,392 | 11.5% |
| VECTORREF | 32 | small | 3,702,784 | 3,178,496 | 3,637,248 | 14.2% |
| VECTORREF | 32 | large | 3,702,784 | 3,276,800 | 3,899,392 | 11.5% |
| DOCREF | 32 | small | 3,702,784 | 3,178,496 | 3,637,248 | 14.2% |
| DOCREF | 32 | large | 3,702,784 | 3,276,800 | 3,899,392 | 11.5% |
| ARRAY | — | small | 3,538,944 | 3,178,496 | 3,276,800 | 10.2% |
| ARRAY | — | large | 3,538,944 | 3,506,176 | 4,128,768 | 0.9% |
| DOCREF | 1 | small | 3,702,784 | 3,112,960 | 3,637,248 | 15.9% |
| DOCREF | 1 | large | 3,702,784 | 3,211,264 | 3,899,392 | 13.3% |
| DOCREF | 4096 | small | 3,702,784 | 3,637,248 | 3,637,248 | 1.8% |
| DOCREF | 4096 | large | 3,702,784 | 3,702,784 | 3,899,392 | 0.0% |

### Default embedded file

| Type | Names | Range | Previous native (B) | Compact native (B) | TEXT (B) | Native saving |
|---|---:|---|---:|---:|---:|---:|
| ROWREF | 32 | small | 875,620 | 700,261 | 894,985 | 20.0% |
| ROWREF | 32 | large | 875,620 | 708,580 | 904,284 | 19.1% |
| VECTORREF | 32 | small | 875,632 | 700,273 | 894,985 | 20.0% |
| VECTORREF | 32 | large | 875,632 | 708,592 | 904,284 | 19.1% |
| DOCREF | 32 | small | 875,620 | 700,261 | 894,985 | 20.0% |
| DOCREF | 32 | large | 875,620 | 708,580 | 904,284 | 19.1% |
| ARRAY | — | small | 863,328 | 769,120 | 808,156 | 10.9% |
| ARRAY | — | large | 863,328 | 842,848 | 1,449,052 | 2.4% |
| DOCREF | 1 | small | 875,620 | 699,393 | 894,985 | 20.1% |
| DOCREF | 1 | large | 875,620 | 707,712 | 904,284 | 19.2% |
| DOCREF | 4096 | small | 875,620 | 891,877 | 894,985 | -1.9% |
| DOCREF | 4096 | large | 875,620 | 887,908 | 904,284 | -1.4% |

### Paged SQL latency

Each cell shows the previous and compact medians in milliseconds. For scans, filters and joins, the summary takes the median within each database first and then across three fresh databases. References use 32 collection names. The first scan follows reopening and the subsequent scans reuse the same runtime.

| Type | Range | Open | First scan | Warm scan | Equality filter | Equality join | Insert and checkpoint | Delete and checkpoint |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| ROWREF | small | 85.27 / 91.75 | 21.02 / 27.52 | 16.98 / 17.90 | 2.83 / 2.88 | 16.97 / 17.07 | 530.72 / 529.70 | 489.35 / 490.42 |
| ROWREF | large | 92.36 / 91.31 | 24.44 / 21.33 | 19.34 / 17.18 | 2.95 / 2.89 | 17.87 / 15.67 | 540.95 / 568.88 | 454.95 / 520.35 |
| VECTORREF | small | 79.23 / 83.11 | 21.79 / 22.55 | 18.52 / 17.48 | 2.94 / 2.90 | 15.87 / 16.98 | 507.70 / 524.95 | 509.16 / 465.34 |
| VECTORREF | large | 84.33 / 101.82 | 32.07 / 31.06 | 16.99 / 25.76 | 2.86 / 3.49 | 15.45 / 16.56 | 644.23 / 539.14 | 535.52 / 638.08 |
| DOCREF | small | 86.47 / 82.25 | 21.16 / 57.93 | 17.02 / 17.01 | 2.90 / 2.84 | 15.31 / 17.73 | 537.50 / 750.98 | 438.02 / 563.53 |
| DOCREF | large | 79.59 / 79.10 | 20.76 / 19.61 | 16.32 / 16.76 | 2.83 / 2.86 | 15.01 / 16.54 | 498.11 / 508.29 | 432.91 / 469.21 |
| ARRAY | small | 95.20 / 80.94 | 24.75 / 21.76 | 22.59 / 18.66 | 1.66 / 1.47 | — | 522.48 / 505.17 | 461.11 / 403.06 |
| ARRAY | large | 95.25 / 105.71 | 23.35 / 26.44 | 24.23 / 62.56 | 1.63 / 2.01 | — | 622.24 / 602.73 | 750.51 / 800.38 |

### Default embedded SQL latency

Each cell shows the previous and compact medians in milliseconds. For scans, filters and joins, the summary takes the median within each database first and then across three fresh databases. References use 32 collection names. The first scan follows reopening and the subsequent scans reuse the same runtime.

| Type | Range | Open | First scan | Warm scan | Equality filter | Equality join | Insert and checkpoint | Delete and checkpoint |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| ROWREF | small | 39.32 / 59.19 | 100.72 / 114.09 | 22.09 / 17.30 | 2.98 / 2.88 | 11.35 / 11.38 | 583.89 / 726.27 | 188.17 / 157.66 |
| ROWREF | large | 30.11 / 30.08 | 68.08 / 80.38 | 17.42 / 16.83 | 2.92 / 2.90 | 11.06 / 11.04 | 410.58 / 469.90 | 189.42 / 152.48 |
| VECTORREF | small | 37.63 / 35.98 | 98.17 / 79.06 | 17.76 / 19.23 | 2.83 / 2.96 | 11.19 / 10.77 | 783.16 / 660.48 | 150.68 / 192.17 |
| VECTORREF | large | 40.70 / 55.98 | 109.58 / 94.14 | 17.11 / 16.81 | 2.83 / 2.90 | 11.10 / 11.84 | 654.39 / 596.36 | 190.32 / 198.02 |
| DOCREF | small | 44.20 / 46.09 | 106.39 / 99.67 | 18.23 / 20.11 | 2.92 / 2.99 | 11.84 / 12.71 | 790.73 / 621.91 | 159.22 / 150.27 |
| DOCREF | large | 24.57 / 30.48 | 91.18 / 70.04 | 19.58 / 17.41 | 3.00 / 2.85 | 11.35 / 11.42 | 486.43 / 436.27 | 194.68 / 141.44 |
| ARRAY | small | 56.88 / 30.48 | 98.23 / 93.18 | 19.18 / 20.45 | 1.46 / 1.48 | — | 563.37 / 544.78 | 148.17 / 107.29 |
| ARRAY | large | 48.63 / 42.49 | 93.48 / 179.34 | 18.89 / 18.36 | 1.41 / 1.35 | — | 667.06 / 562.68 | 163.67 / 194.43 |

### Targeted SQL repeats

Two paged workloads with wide spreads in the primary run were repeated on five additional fresh databases per version. Values below are the medians for those five repeats in milliseconds.

| Type and range | First scan | Warm scan | Equality filter | Equality join |
|---|---:|---:|---:|---:|
| VECTORREF large | 24.40 / 27.66 | 19.16 / 19.84 | 2.97 / 2.96 | 17.31 / 15.76 |
| DOCREF small | 23.97 / 26.65 | 18.92 / 18.67 | 2.90 / 2.87 | 17.18 / 17.30 |

### Physical tree operations

Each timing covers the entire batch. The deletion timing ends before the final sync. The test synchronizes the file and verifies all survivors after reopening.

| Operation | Legacy records | Compact records | Change |
|---|---:|---:|---:|
| 4,096 point reads (ms) | 19.79 | 19.56 | -1.2% |
| 3,276 deletes with rebalancing (ms) | 54.88 | 56.79 | +3.5% |
| Pages freed | 54.00 | 22.00 | -59.3% |

The measurements include every repetition, per-query times, WAL sizes, the number of dictionary pages, embedded snapshot payload lengths and a seven-run physical cross-check. [Raw measurements](../../../bench/results/compact-native-storage-2026-12-02/measurements.json)

## Reproduction

Build the ignored `compact_native_storage_benchmark` integration test in each checkout with `cargo test --release -p reddb-io-server --test compact_native_storage_benchmark --no-run`. On the baseline, copy the benchmark function, its imports and the `open` helper from the candidate. Build the candidate's physical fixture with `cargo test --release -p reddb-io-engine --test btree_bulk_boundaries --no-run`. Use a separate Cargo target directory for each checkout and pass the three executable paths to the driver.

```text
python bench/query/compact_native_storage.py BEFORE AFTER TREE paged-results --repetitions 3
python bench/query/compact_native_storage.py BEFORE AFTER TREE embedded-results --embedded --repetitions 3
python bench/query/compact_native_storage.py BEFORE AFTER TREE text-paged --text-control --repetitions 1
python bench/query/compact_native_storage.py BEFORE AFTER TREE text-embedded --embedded --text-control --repetitions 1
python bench/query/compact_native_storage.py BEFORE AFTER TREE focused --repetitions 5 --case VECTORREF/32/large --case DOCREF/32/small
```
