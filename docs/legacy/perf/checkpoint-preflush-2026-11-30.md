# Checkpoint writeback before writer admission

> Historical experiment from [#3063](https://github.com/reddb-io/reddb/tree/aef9d0f17e63d2399f4113f467f50d8621b466b9). The preflush path attempted 50 batches and wrote zero pages. The experiment did not demonstrate a benefit before writer admission. The experimental code and its environment flag are confined to that revision. This report preserves the measurements.

The experimental checkpoint entry point writes already-dirty pager images before acquiring the
publication lock and admitting the checkpoint. Each attempt takes pager ownership for a bounded
batch and releases it before another batch. With `--bounded-disk-residency`, the pager still
honors the VFS read-buffer limit. The existing lock, dirty-page ownership and staged-batch rules
apply. The flag `REDDB_EXPERIMENTAL_CHECKPOINT_PREFLUSH=1` enables the runtime experiment. The
existing opt-in background writer also uses the corrected pager primitive.

The pager waits for the highest page LSN in each batch to become durable, then uses the normal
protected page-write path. A failed WAL barrier leaves the home images intact and fences writes until
reopen. The final checkpoint owns manifest publication and WAL truncation.

pgrust has dirty physical heap and index buffers available when it starts its checkpoint. It
collects their addresses, sorts by physical locality, paces writes, and flushes WAL through each
permanent page's LSN before writing it. RedDB's bounded UPDATE path retains logical versions in the
resident delta and durably records them in the WAL. Its sparse checkpoint can defer creating
the new row and index page images until it owns the checkpoint epoch.
[pgrust buffer scan and pacing](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/storage/buffer/bufmgr/src/write.rs#L548)
· [pgrust WAL ordering](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/storage/buffer/bufmgr/src/write.rs#L295)

## Latency and throughput

The paired release runs reused the stopped 100,000-row fixtures on the same shared Windows
and NTFS host. Each run updated 8,192 rows with synchronous durability, 1 GiB memory budget
and bounded disk residency. The baseline used the previous phase-tracing binary. The candidate
enabled the runtime preflush with the earlier background checkpoint scheduler absent and the
optional legacy background writer off in both arms. Pair order alternated per scenario and repeat.
The p99 is computed over 128 statements of 64 rows. A bulk case has just one request and
the table shows its wall-clock latency. Throughput covers the timed write requests.

| Secondary B-trees | Update | Concurrent reader | p99 or bulk latency before → after (s) | Rows/s before → after | Preflush attempts / pages |
| ---: | --- | --- | ---: | ---: | ---: |
| 0 | batch, payload | no | 1.15 → 1.03 | 1,123 → 1,115 | 3 / 0 |
| 1 | batch, payload | no | 1.69 → 1.31 | 683 → 904 | 3 / 0 |
| 1 | batch, key | no | 1.26 → 1.85 | 826 → 594 | 4 / 0 |
| 4 | batch, payload | no | 6.27 → 3.97 | 280 → 438 | 4 / 0 |
| 4 | batch, key | no | 10.17 → 2.47 | 188 → 525 | 4 / 0 |
| 0 | bulk, payload | no | 5.98 → 5.08 (one request) | 1,369 → 1,612 | 3 / 0 |
| 1 | bulk, payload | no | 8.04 → 7.32 (one request) | 1,019 → 1,120 | 3 / 0 |
| 1 | bulk, key | no | 6.35 → 6.74 (one request) | 1,291 → 1,215 | 3 / 0 |
| 4 | bulk, payload | no | 17.31 → 27.48 (one request) | 473 → 298 | 3 / 0 |
| 4 | bulk, key | no | 15.39 → 20.11 (one request) | 532 → 407 | 3 / 0 |
| 4 | batch, payload | yes | 2.87 → 4.75 | 609 → 504 | 3 / 0 |
| 4 | bulk, payload | yes | 6.69 → 10.35 (one request) | 1,224 → 791 | 2 / 0 |

The focused repeats used four secondary B-trees and updated an unindexed payload without a
concurrent reader.

| Pair | p99 before → after (s) | Rows/s before → after |
| --- | ---: | ---: |
| 1 | 4.17 → 17.50 | 391 → 110 |
| 2 | 4.37 → 2.79 | 403 → 508 |
| 3 | 3.84 → 5.48 | 499 → 218 |
| Median | 4.17 → 5.48 | 403 → 218 |

The candidate recorded **50 preflush attempts, 0 batches and 0 page
writes** during the timed work. It recorded 49 cold-delta applications under
the writer hold above the 200 ms trace threshold. The cache probe could only flush pages already dirty
before that hold, so the main page work stayed inside the checkpoint. Timing differences on this
shared host cannot be attributed to moving page writes out of the hold. The experiment stays opt-in.

There were 3 deadline retries. Each retry reran both arms with fresh fixture
copies and the same time limits. The successful bulk pair with a reader used 120 seconds for
the write handler and 240 seconds for the recovery checkpoint. The raw results include each
deadline error.

## Result parity and recovery

All 30 runs verified the affected-row counts, the sampled live row ID,
all 100,000 row values and the applicable k1 equality, range and retired-key probes. The harness
verified the rows and index probes in the running server, after terminating the process without
graceful shutdown, and after checkpoint and reopen.

The separate paired cut used 2,048 acknowledged updates on the four-index fixture. The process
was killed after the cold-delta trace and before the writer-hold completion event. Both builds
recovered the acknowledged updates, all rows, the sampled row ID and the k1, k2 and k4 probes.
The candidate recorded its preflush immediately before entering the checkpoint. Its preflush
reported zero eligible pages.

The targeted tests cover a real bounded writeback with WAL advancement, refusal to touch home
pages without a WAL barrier, restoration of a torn page from double-write protection, and sparse
checkpoint recovery.

To rerun the measurement, use the row fixtures and case matrix from the linked harness. Set
`REDDB_EXPERIMENTAL_CHECKPOINT_PREFLUSH=1` for candidate servers and leave it off for the
baseline. Enable tracing at INFO for `reddb::checkpoint`, `reddb_server::storage::unified::store::impl_pages`
and `reddb_server::storage::unified::store::checkpoint_cold_append` to correlate preflush and
the writer hold.

[Raw results, source revisions and trace counters](../../../bench/results/checkpoint-preflush-2026-11-30/before-after.json)
· [UPDATE harness at the measured workload revision](https://github.com/reddb-io/reddb/blob/c962f124c9f8219adac9ab06ef4a511191b3731d/bench/query/versioned_update.py)
