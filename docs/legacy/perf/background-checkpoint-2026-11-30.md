# Early background volume checkpoints

> Historical experiment from [#3062](https://github.com/reddb-io/reddb/tree/55d18593b6a0d80b62acd6d47dc53d3a9f80dc61). Starting a volume checkpoint at seven eighths of the threshold reduced throughput from 421 to 163 rows/s and increased p99 from 3.72 s to 10.85 s in the focused comparison. The experimental code and its environment flag are confined to that revision. This report preserves the measurements.

The experiment signals one background worker when an already published collection reaches
seven eighths of the ordinary volume threshold. The worker rechecks demand under the existing
checkpoint admission and publication guards. The ordinary inline path remains available at the
existing threshold and under memory or WAL-reference pressure. The acknowledged WAL writes
and durable checkpoint publication run through the existing paths.

The behavior is opt-in for local paged stores with bounded disk residency. Set
REDDB_EXPERIMENTAL_BACKGROUND_CHECKPOINT=1 for the experimental arm. As in pgrust, the
volume trigger can hand off to a worker. RedDB still excludes writers while its checkpoint
publishes the current durable generation.
[pgrust WAL trigger](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/access/transam/transam_xlog/src/write.rs#L724)
· [pgrust checkpointer](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/postmaster/checkpointer/src/lib.rs#L757)

## Paired 100,000-row runs

Reference build bab6a9ebc. Experimental build a96d3240b.
Both builds used the existing UPDATE target selector, the same stopped fixtures, synchronous
grouped WAL durability, a 1 GiB memory budget, and loopback HTTP on the shared Windows host.
Each arm updated 8,192 rows. The order of the two arms alternated across matrix cells and pairs.
The existing harness checked correctness and emitted the per-request time samples.
[Harness source](https://github.com/reddb-io/reddb/blob/c962f124c9f8219adac9ab06ef4a511191b3731d/bench/query/versioned_update.py)

### Complete matrix

The timing column is p99 for the 128-request cases and the duration of the single request
for each bulk case. The last column counts completed background checkpoints in the live
experimental process. It can include a checkpoint overlapping the post-write verification.

| Secondary B-trees | Requests × rows | Changed column | Reader | Tail or single request (s) | Rows/s | Background checkpoints |
| ---: | ---: | --- | --- | ---: | ---: | ---: |
| 0 | 128 × 64 | payload | Off | 1.22 → 2.13 | 960 → 645 | 4 |
| 1 | 128 × 64 | payload | Off | 3.67 → 3.39 | 373 → 378 | 4 |
| 1 | 128 × 64 | key | Off | 1.67 → 1.60 | 623 → 794 | 4 |
| 4 | 128 × 64 | payload | Off | 4.09 → 2.56 | 464 → 547 | 4 |
| 4 | 128 × 64 | key | Off | 5.32 → 8.47 | 306 → 173 | 5 |
| 0 | 1 × 8,192 | payload | Off | 5.21 → 5.41 | 1,574 → 1,515 | 0 |
| 1 | 1 × 8,192 | payload | Off | 8.06 → 8.17 | 1,016 → 1,003 | 0 |
| 1 | 1 × 8,192 | key | Off | 7.45 → 7.76 | 1,100 → 1,056 | 0 |
| 4 | 1 × 8,192 | payload | Off | 22.88 → 22.86 | 358 → 358 | 0 |
| 4 | 1 × 8,192 | key | Off | 15.81 → 9.07 | 518 → 904 | 0 |
| 4 | 128 × 64 | payload | On | 22.59 → 5.20 | 131 → 348 | 4 |
| 4 | 1 × 8,192 | payload | On | 6.81 → 9.66 | 1,203 → 848 | 0 |

The experimental arm lowered p99 in 4 of 6 batch scenarios and raised
throughput in 4. The matrix contains one paired sample per scenario.
The live bulk runs completed zero background checkpoints. Their timings serve as controls.

### Three additional pairs for the primary scenario

Four secondary B-trees, an unindexed payload update, and no reader.

| Pair | p99 before → after (s) | Rows/s before → after |
| ---: | ---: | ---: |
| 1 | 5.32 → 7.48 | 327 → 211 |
| 2 | 3.72 → 10.85 | 421 → 163 |
| 3 | 2.78 → 15.35 | 518 → 123 |
| Median | 3.72 → 10.85 | 421 → 163 |

The median p99 rose by 191.7% and median throughput fell by 61.3%. The paired runs evaluate
early signaling and the worker together on a shared host.

For 39 of 40 completed background checkpoints, the worker interval covered at least
80% of a matching audited UPDATE's time on the server.
Each primary repeat logged four checkpoints holding writers in the reference and five in
the experimental arm. All three extra primary pairs had worse p99 and throughput. The mode
stays experimental and disabled by default.

## Parity and recovery

All 30 executions verified affected-row counts, all 100,000 stored rows, a sampled stable
row identifier, and the relevant secondary index reads. The harness repeated the row
and index comparisons after force-killing the process and after issuing a checkpoint and
reopening again.

Two interruption pairs used a fixture with four B-trees and 1,792
WAL-acknowledged updates. In the first pair, the reference exited with pending WAL and
the candidate exited as its background checkpoint started. The second pair exited after
applying the cold delta, during an explicit checkpoint on the reference and during a
background checkpoint on the candidate. Both pairs recovered the acknowledged rows and
sampled row identity with a nonempty WAL, then passed verification after checkpoint and reopen.

Additional equality probes on k1, k2, and k4 returned the expected rows. Equality by k3
returned empty for -1792 and -99999 in both builds on the untouched fixture. The arithmetic
predicate found -1792 on the untouched fixture. After recovery, the equality and arithmetic
probes matched between both builds in each interruption pair. The complete row comparison
verified the stored k3 values.

[Paired runs](../../../bench/results/background-checkpoint-2026-11-30/before-after.json)
· [Interrupted checkpoint runs](../../../bench/results/background-checkpoint-2026-11-30/interrupted-checkpoint.json)
· [Checkpoint overlap](../../../bench/results/background-checkpoint-2026-11-30/overlap.json)
· [Index control](../../../bench/results/background-checkpoint-2026-11-30/index-control.json)

Two attempts with a concurrent reader reached the handler deadline. Both pairs passed on
fresh copies with the ordinary 30-second write and 120-second recovery checkpoint limits.
The JSON records the discarded attempts.
