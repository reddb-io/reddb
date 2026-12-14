# Where batched UPDATE waits during checkpoints

Before an autocommit statement, RedDB checks whether a large collection is approaching its bounded
checkpoint delta. When it selects a volume-triggered checkpoint, the statement runs the checkpoint
before selecting its rows. The sparse checkpoint publishes the changed rows and their secondary
postings within the same ownership epoch. Its work is part of the collection phase in the existing
trace. The later index phase measures the derived trees that need separate construction.

## Traced 100,000-row benchmark

The existing versioned-UPDATE harness ran against fresh copies of the same checkpointed fixtures.
Each process changed 8,192 rows in 128 requests of 64 rows, with synchronous durability, a 1 GiB
budget and bounded disk residency. The focused cases ran without a concurrent reader. Tracing was
enabled for checkpoint phases on the shared Windows and NTFS host. The first runs used the same two
release binaries as the [UPDATE target report](update-target-range-2026-11-30.md).
[Harness source](https://github.com/reddb-io/reddb/blob/c962f124c9f8219adac9ab06ef4a511191b3731d/bench/query/versioned_update.py)

| Four secondary B-trees | p50 before → after (ms) | p99 before → after (s) | Rows/s before → after |
| --- | ---: | ---: | ---: |
| Unindexed payload | 266.75 → 31.61 | 4.71 → 4.46 | 154 → 516 |
| Indexed key | 254.65 → 31.53 | 4.72 → 2.40 | 160 → 671 |

All 14 checkpoint holds in these four processes overlapped the audited interval of an UPDATE. The
holds accounted for 87.5% to 98.3% of the server time of the overlapping statements. The trace
reported zero full collection republications, and the separate index-build phase rounded to 0 ms.
The 15–19 second requests from the original matrix did not recur in this sample. The longest
matching request took 4.95 seconds.

With the optimized selector and an unindexed payload update, the same fixtures with 0, 1 and 4
secondary B-trees yielded the following phase medians. Each row represents one process run. The
sync-sensitive phases varied across this shared host.

| Secondary B-trees | Checkpoints | Writers held (ms) | Collection phase (ms) | Publication phase (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 4 | 1,206 | 697 | 391 |
| 1 | 4 | 1,606 | 900 | 648 |
| 4 | 3 | 4,381 | 1,747 | 2,174 |

## Physical phases

The instrumented build split the collection phase into validation, row-page writes and
secondary-posting writes. It split the catalog switch into preparation, data-page sync and
publication of the new manifest reference. Both events use the 200 ms checkpoint logging
threshold. Catalog switches whose own total stayed below that threshold have no component timings.

| Changed column | UPDATE p50 (ms) | UPDATE p99 (s) | Cold deltas | Median postings (ms) | Median row pages (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Unindexed payload | 31.48 | 2.11 | 3 | 1,292 | 304 |
| Indexed key | 33.71 | 7.14 | 4 | 1,330 | 331 |

Applying secondary postings took 70% to 77% of each measured cold
delta. That phase includes both bulk insertion and deletion of old postings. The trace measures
them together. A user column can keep its value while its new physical row needs a new posting.

Across the five catalog switches captured over the threshold, page sync ranged from
203 to 11,973 ms and publishing the manifest reference ranged from 3 to 65 ms.
The indexed-key run reproduced a 17.10-second UPDATE over IDs 7,680 through 7,743.
Its checkpoint held writers for 16.98 seconds. The catalog switch took 15.16 seconds,
including 3.18 seconds of preparation, 11.97 seconds of page sync and 3 ms to publish
the manifest reference. Sync includes dirty-page writeback and the durability barriers
in the pager. The trace does not time those operations individually.

## Design comparison

pgrust's WAL writer requests a checkpoint on WAL volume. In postmaster mode this wakes the
checkpointer, and the WAL-volume request omits CHECKPOINT_WAIT. That checkpointer can pace
dirty-buffer writes while it is on schedule. RedDB's volume trigger currently executes the
checkpoint in the statement path to keep pending changes inside the bounded delta. Moving the
request earlier would need to account for delta and WAL-reference headroom and for the time
writers remain excluded during publication.
[WAL volume trigger](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/access/transam/transam_xlog/src/write.rs#L724)
· [Checkpointer signaling](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/postmaster/checkpointer/src/lib.rs#L757)
· [Write pacing](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/postmaster/checkpointer/src/lib.rs#L665)

## Result parity and recovery

All eight processes verified affected-row counts, all 100,000 row values, and index lookup
results after forced process exit and after checkpoint and reopen. The benchmark retained
the existing 30-second write and 120-second recovery checkpoint deadlines.

For the traced replay, set the harness server environment to enable INFO for the
reddb_server::storage::unified::store::impl_pages and
reddb_server::storage::unified::store::checkpoint_cold_append tracing targets. Run the
four-B-tree, 64-row batch cases for payload and key changes. Use the same stopped fixtures
for the 0- and 1-secondary controls. Compare the emitted checkpoint start/end interval with
the audited UPDATE interval.

[Checkpoint events and benchmark samples](../../../bench/results/update-checkpoint-tail-2026-11-30/phases.json)
