# Paged HASH joins with 1,028 pending document changes

Both binaries started from copies of the same 16,000-document text-key
fixture, with nine probe keys and 3,072-byte document bodies. After the
preparation checkpoint, each binary acknowledged the same insert, delete
and two key changes from the earlier dirty benchmark. One additional
statement changed the keys of 1,024 existing nonmatching documents. The
live document count remained 16,000. WAL durability was synchronous, and
the benchmark disabled the background writer and result cache.

| Metric | Previous path | Larger resident batch |
| --- | ---: | ---: |
| First join after WAL replay, median | 615.71 ms | 11.32 ms |
| Warm join after WAL replay, median | 561.13 ms | 9.28 ms |
| Peak process RSS on first join, median | 222.11 MiB | 78.27 MiB |
| Process read bytes on first join, median | 69.50 MiB | 688 KiB |
| Live join after the writes, one observation | 647.44 ms | 10.73 ms |

Six alternating fresh-process pairs ran eight warm queries per process.
The 108 timed queries and both live queries matched the 17 expected rows,
including row order and value types. Both binaries retained all 1,024
additional updates after the process was killed. The previous binary
also opened a copy of the new binary's database and WAL and verified the
same rows and update count. The new join examined 2,054 resident physical
versions both live and after replay. After replay it passed 19 physical
candidates to the executor, including five from the resident rows.
[Raw observations](../../../bench/results/paged-hash-large-overlay-2026-12-01/comparison.json)

The Windows host had no Cargo or rustc processes at the checks before and
after timing. Each first query was measured after RedDB became ready. The
operating system cache could remain warm between launches, and the read
counts are process counters.

## Coverage and fallback

The join pins the paired trees, reads up to 1,024 base postings outside the
publication lock, then confirms the installed base still matches. Under
the lock it checks only those physical IDs for shadowing and projects the
resident join keys. It keeps no list of unrelated resident IDs. Work under
the lock is bounded by 4,096 resident rows, 16 MiB of estimated row size and
the existing 64 KiB per-row limit. The 256-candidate materialization limit
and the scan fallback still apply. The executor rechecks snapshot
visibility and full key equality. The write path and disk format are shared
with the previous binary.

Cargo check and the release build ran sequentially with two jobs. Seven
Python harness tests passed. The focused Rust reopen regression ran against
the release library with 300 extra pending inserts, duplicate text keys
and an outer join.
