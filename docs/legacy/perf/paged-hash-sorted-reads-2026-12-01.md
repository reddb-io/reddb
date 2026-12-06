# Sorted primary reads for paged document joins

Both release binaries used copies of the previous dense fixture with 16,000
documents, 3,072-byte bodies and nine text probe keys. The same insert, two
key updates and delete after the preparation checkpoint left 513 matches.
The harness used synchronous WAL durability and disabled the background
writer and result cache.

| Metric | Independent point probes | Reused B-tree leaf |
| --- | ---: | ---: |
| First join after WAL replay, median | 48.37 ms | 39.93 ms |
| Warm join after WAL replay, median | 41.63 ms | 32.39 ms |
| Peak process RSS on first join, median | 56.98 MiB | 56.79 MiB |
| Process read bytes on first join, median | 3.24 MiB | 3.26 MiB |
| Live join after the writes, one observation | 45.31 ms | 35.91 ms |

The first-query median fell by 17% and the warm median by 22%. The harness
alternated the binaries across six pairs of fresh processes with eight warm
queries per process. All 108 timed responses and both live responses matched
the same 513 rows in order and type. The previous binary also recovered the
same rows from a copy of the candidate's database and WAL. Timing began
after readiness. The Windows file cache could persist across launches, and
read counts came from process counters.
[Raw observations](../../../bench/results/paged-hash-sorted-reads-2026-12-01/comparison.json)

Neither process check at the start and end of the benchmark found Cargo or
rustc. Cargo check and the release build had run sequentially with two jobs.
The seven Python harness tests and the focused Rust reopen regression passed.

A separate debug trace after replay measured 22.52 ms to load and prepare
the 513 candidates. Building the query records took 10.91 ms of that total,
about 48%. The rest included storage reads, entity decoding, visibility and
memory admission. The trace reports one observation outside the timed pairs.

## Publication during reads

The reader pins the backing generation while it reuses a leaf. Each RID
still checks resident entities and physical removals first. Once another
generation becomes current, the reader uses ordinary point lookups for its
remaining RIDs. An overlapping checkpoint may need to publish a replacement
tree while the previous generation is pinned. A separate test verified join
results across six concurrent checkpoint requests, again after each
checkpoint, and after reopening the database.
