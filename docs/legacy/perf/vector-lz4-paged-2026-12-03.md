# Selective LZ4 below 1 KiB for paged VECTOR rows

For repeating coordinates the selective writer reduced allocation by 60.0% relative to the original VECTOR and 6.8% relative to TEXT. Inserts through checkpoint took 30.1% less time than the original VECTOR in the paired comparison. All qualifying vector row slots inspected in this fixture used the LZ4 flag. For irregular coordinates they all retained the raw flag. Paired allocation then stayed level with the original VECTOR and was 52.2% lower than TEXT. The irregular write-time interval included both a gain and a regression.

The main timing run did not resolve a read-latency change relative to the original VECTOR for either pattern. In the same-reader control, opening and scanning the repeating compressed file took 26.4% less time; the warm scan change was −0.4% (95% interval −6.4% to +5.3%). The irregular control showed no clear difference on either metric. These measurements cover full scans with a warm OS cache on this host; TEXT scans return JSON strings and exclude parsing coordinates. The prototype remains experimental.

The experiment extends the existing paged B-tree cell writer. It examines single-column SQL row frames under 1,024 bytes for a native VECTOR and tries the existing LZ4 encoder on that row. The encoder retains raw bytes when the compressed block with its length header would not save space. Reads use the existing flag and expansion routine. SQL schema, WAL and the cell format keep their existing representations.

## Measured workload

The baseline is the engine used for the disk audit (`f4e0f5327`), and the trial is `3160426e5`. Both release workers used Rust 1.100.0, the same SQL benchmark and the PrimaryReplicaDev paged profile on Windows. Each database contained 4,096 distinct 128-dimensional vectors, or their equivalent compact JSON text. Each pattern generated its 4,096 rows by permuting eight coordinates. The repeating pattern cycles through 17 exactly representable fractions. The irregular pattern uses 128 seeded pseudorandom float32 values. In particular, the irregular case varies more within a vector than across vectors.

Each of 12 matched rounds per pattern wrote three fresh databases, cycling through all six writer orders twice. Writes cover sixteen batches of 256 SQL parameters and a durable checkpoint. Input generation, table creation and process startup are outside the timing. The allocation is the sum of all closed files measured by Windows FileStandardInfo, before reopening for reads. A fresh process opened each file, timed a full materialized SQL scan and repeated that scan five times. Each scan checked all 4,096 encoded results against the original input, including the exact float32 bytes. The original reader also verified the new files for both patterns. The OS cache was warm. The warm scan can use runtime-resident values.

## File size and SQL latency

Times in milliseconds are medians of per-process measurements. The warm figure first takes the median of five scans per process. The table compares medians of matched percentage changes within rounds. Per-pattern intervals are two-sided distribution-free sign intervals for the median. Negative changes favor the selective LZ4 writer.

### Repeating coordinates

| Measurement | Baseline VECTOR | Selective LZ4 VECTOR | TEXT | LZ4 vs baseline (95% interval) | LZ4 vs TEXT |
|---|---:|---:|---:|---:|---:|
| Allocated MiB | 11.18 | 4.47 | 4.80 | -60.0% (-60.0% to -60.0%) | -6.8% |
| Inserts, ms | 309.86 | 334.28 | 284.70 | +1.1% (-11.3% to +30.1%) | -0.3% |
| Checkpoint, ms | 1056.06 | 559.44 | 557.67 | -44.6% (-58.0% to -23.4%) | -1.6% |
| Inserts + checkpoint, ms | 1338.06 | 900.92 | 815.08 | -30.1% (-39.4% to -14.9%) | +4.2% |
| Open, ms | 253.72 | 274.54 | 159.50 | +6.4% (-13.1% to +43.2%) | +56.7% |
| First scan, ms | 39.33 | 37.35 | 30.69 | -4.1% (-14.8% to +31.7%) | +16.5% |
| Open + first scan, ms | 293.83 | 313.76 | 192.67 | +3.8% (-13.0% to +46.9%) | +47.1% |
| Warm scan, ms | 27.12 | 34.33 | 19.42 | +30.8% (-20.6% to +61.3%) | +62.8% |

### Irregular coordinates

| Measurement | Baseline VECTOR | Selective LZ4 VECTOR | TEXT | LZ4 vs baseline (95% interval) | LZ4 vs TEXT |
|---|---:|---:|---:|---:|---:|
| Allocated MiB | 11.18 | 11.19 | 23.41 | +0.0% (+0.0% to +0.1%) | -52.2% |
| Inserts, ms | 261.54 | 306.20 | 486.97 | +0.2% (-0.8% to +24.5%) | -24.3% |
| Checkpoint, ms | 858.35 | 867.25 | 1428.73 | -1.0% (-29.6% to +40.2%) | -39.2% |
| Inserts + checkpoint, ms | 1153.18 | 1173.46 | 1827.20 | -1.0% (-22.2% to +32.4%) | -35.8% |
| Open, ms | 227.11 | 198.74 | 198.67 | -5.9% (-31.0% to +180.7%) | +8.7% |
| First scan, ms | 34.59 | 33.24 | 34.90 | -6.7% (-22.1% to +46.8%) | +9.1% |
| Open + first scan, ms | 261.03 | 228.54 | 229.24 | -6.1% (-28.7% to +165.2%) | +6.4% |
| Warm scan, ms | 25.35 | 23.47 | 20.52 | -0.7% (-24.6% to +296.7%) | +35.3% |

## Physical verification

In the first round, the driver also inspected leaf slots with eight-byte keys and decoded row lengths matching the fixture. Counts describe physical slots.

| Pattern | Writer | Raw slots | LZ4 slots | Cell bytes, min to max |
|---|---|---:|---:|---:|
| repeating | baseline | 8192 | 0 | 560 to 562 |
| repeating | lz4 | 0 | 8192 | 125 to 153 |
| repeating | text | 0 | 8192 | 145 to 174 |
| irregular | baseline | 8192 | 0 | 560 to 562 |
| irregular | lz4 | 8192 | 0 | 560 to 562 |
| irregular | text | 0 | 8192 | 1402 to 1427 |

## Same-reader control

The candidate reader also opened fresh copies of four independent closed VECTOR fixtures (original and selective storage, both patterns). Twelve paired rounds alternated which file opened first and checked every float after each scan. These additional reads isolate the stored representation using one executable. The same reader and writer revisions used the locked source graph, compiler, release profile and crate build identifiers. Some dependency binary fingerprints differed between independent builds.

| Pattern | Metric | Original file, ms | Selective file, ms | Paired change (95% interval) |
|---|---|---:|---:|---:|
| repeating | Open + first scan | 478.98 | 313.44 | -26.4% (-47.2% to -6.7%) |
| repeating | Warm scan | 27.79 | 28.04 | -0.4% (-6.4% to +5.3%) |
| irregular | Open + first scan | 548.03 | 426.09 | +3.0% (-30.5% to +15.0%) |
| irregular | Warm scan | 28.14 | 28.40 | +0.9% (-15.9% to +15.5%) |

[Same-reader samples](../../../bench/results/vector-lz4-paged-2026-12-03/same-reader.jsonl)

## Reproduction

Build the same `vector_lz4_paged` release example at each engine revision, copying the worker and its vector fixture helper into the baseline checkout. Run `python bench/query/vector_lz4_paged.py BASELINE CANDIDATE samples.jsonl --cycles 2`.

[Raw process measurements](../../../bench/results/vector-lz4-paged-2026-12-03/samples.jsonl) and [paired summaries](../../../bench/results/vector-lz4-paged-2026-12-03/summary.json).
