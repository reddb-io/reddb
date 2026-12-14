# Selecting UPDATE targets with the paged primary-key hash

pgrust plans the input to `ModifyTable` as a child path. A primary-key constraint defaults to a
B-tree, so a suitable range can feed the write operator through an `IndexScan`. Gravity reads the
tuple IDs from that scan and checks row visibility under the scan's snapshot.
[ModifyTable](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/optimizer/plan/planner/src/createplan.rs#L2392)
· [Primary-key access method](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/parser/parse_utilcmd/src/lib.rs#L2712)
· [IndexScan](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/optimizer/plan/planner/src/createplan.rs#L1646)
· [Gravity index walk](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/gravity/hosts/src/ops/scan/index_window.rs#L367)

RedDB already has an automatic equality index on `id` in the fixture and supports range scans on
explicit B-trees. For an eligible short range on a native `INTEGER` primary key, RedDB now uses exact
point probes in the existing paged hash index, when one covers that column. The statement still
rechecks candidate visibility and the original predicate. Existing point and ordered index paths
keep priority. The hash path uses up to 128 keys, and at most one key per 32 physical rows. The
range must have two literal bounds or use `BETWEEN`, and its table must have its original declared
schema. Broad ranges, explicit writer transactions and lookups that cannot establish complete
postings retain the existing scan. This changes selection only, with no new index, on-disk
representation, or parser syntax.

## Measurement

The existing harness ran the same loopback HTTP workload against release builds of base `3ba44e0b3`
and candidate `65859a3d1`. Every process started with a fresh copy of the same checkpointed fixture for its index
count. Each fixture contained 100,000 rows. Each run changed 8,192 rows, using 128 requests of 64
rows or one request of 8,192 rows. Writes were synchronous and bounded disk residency was enabled.
The machine used Windows and NTFS. The numbers are shared-host observations. The bulk cells measure
one write request per engine. [Harness source](https://github.com/reddb-io/reddb/blob/c962f124c9f8219adac9ab06ef4a511191b3731d/bench/query/versioned_update.py)

The memory budget was 1GiB. Timed requests generally used the existing 30-second handler limit. The
recovery checkpoint used the harness's 120-second limit.

### Twelve paired cases

| Secondary B-trees | Requests × rows | Changed column | Reader | p50 (ms) | p95 (ms) | Rows/s | Peak RSS (MiB) |
| ---: | ---: | --- | --- | ---: | ---: | ---: | ---: |
| 0 | 128 × 64 | payload | Off | 269.62 → 31.60 | 467.43 → 58.77 | 164 → 1,036 | 114.5 → 94.2 |
| 1 | 128 × 64 | payload | Off | 266.08 → 32.55 | 474.14 → 85.06 | 186 → 589 | 126.1 → 96.5 |
| 1 | 128 × 64 | key | Off | 312.25 → 32.72 | 1,537.60 → 66.04 | 111 → 777 | 131.3 → 97.0 |
| 4 | 128 × 64 | payload | Off | 268.07 → 50.49 | 858.55 → 429.11 | 158 → 113 | 189.2 → 170.5 |
| 4 | 128 × 64 | key | Off | 256.06 → 71.34 | 481.60 → 547.62 | 162 → 115 | 170.8 → 170.1 |
| 0 | 1 × 8,192 | payload | Off | 22,244.74 → 12,097.46 | — | 368 → 677 | 133.7 → 131.6 |
| 1 | 1 × 8,192 | payload | Off | 8,381.66 → 7,217.67 | — | 977 → 1,135 | 147.6 → 149.1 |
| 1 | 1 × 8,192 | key | Off | 6,006.81 → 18,685.28 | — | 1,364 → 438 | 147.7 → 151.4 |
| 4 | 1 × 8,192 | payload | Off | 13,331.93 → 14,524.44 | — | 614 → 564 | 197.5 → 197.8 |
| 4 | 1 × 8,192 | key | Off | 12,630.02 → 26,089.70 | — | 649 → 314 | 196.7 → 198.2 |
| 4 | 128 × 64 | payload | On | 303.47 → 31.52 | 1,454.18 → 70.62 | 135 → 410 | 177.6 → 143.2 |
| 4 | 1 × 8,192 | payload | On | 3,531.10 → 6,798.24 | — | 2,320 → 1,205 | 163.0 → 253.8 |

### Primary case repeated

The three additional pairs alternated which build ran first. Each number below is the median across
the corresponding three processes.

| Metric | Baseline → candidate |
| --- | ---: |
| p50 (ms) | 287.40 → 32.34 |
| p95 (ms) | 974.19 → 197.95 |
| p99 (ms) | 13,023.16 → 4,608.53 |
| Rows/s | 89 → 310 |
| Peak RSS (MiB) | 196.0 → 137.7 |

Median statement latency fell by 89% and median throughput rose 3.48×. All six batched scenarios
in the main matrix lowered p50. In two matrix cases with four indexes and no reader, throughput
fell roughly 29% as several requests lasted more than 10 seconds near volume-driven checkpoints.
The single-request controls exceeded the hash range limit and used the existing selection path.
Each control is one observation per build and the observed changes varied widely.

## Result parity and recovery

All 30 full-size executions checked the affected row count for every request, verified every row and
its values, and checked a sampled public row ID before and after the writes. For indexed fixtures
they verified secondary equality and range lookups and checked that a changed key no longer appeared
at its old value. They repeated row and index verification after killing the process and after
issuing a checkpoint and reopening again.

[Raw matrix](../../../bench/results/update-target-range-2026-11-30/matrix.json) · [Raw primary
repeats](../../../bench/results/update-target-range-2026-11-30/primary-repeats.json)

Both builds also opened database files created by the Windows v1.43.10 release. They verified all
256 rows and the secondary indexes after updating eight rows in two batches, killing the process,
reopening, and checkpointing. [Compatibility
run](../../../bench/results/update-target-range-2026-11-30/compat-14310.json)

A separate crash check found the paged WAL had grown from 8 to 1,588 bytes on both builds after the
process kill and before reopening. It verified all rows, a sampled public row ID, and the index
lookups after both restarts. [WAL check](../../../bench/results/update-target-range-2026-11-30/pending-wal.json)

The raw results record discarded timeout attempts. Each retained pair used fresh copies of the
fixture and identical deadlines across both builds.

Both builds used a 120-second live handler limit for `4-btree-bulk-key-r0-01` after the 30-second
deadline was exceeded.

Both builds used a 120-second live handler limit for `4-btree-bulk-payload-r1-01` after the
30-second deadline was exceeded.
