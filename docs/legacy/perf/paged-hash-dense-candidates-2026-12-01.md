# Paged HASH joins with 513 matching documents

Both binaries used copies of the same 16,000-document fixture with
3,072-byte bodies and nine text probe keys. Eight keys each matched 64
documents at the checkpoint. One insert, two key updates, and one delete
left 513 matches and kept the live document count at 16,000. The harness
used synchronous WAL durability and disabled the background writer and
result cache.

| Metric | Previous path | Larger candidate batch |
| --- | ---: | ---: |
| First join after WAL replay, median | 626.37 ms | 49.65 ms |
| Warm join after WAL replay, median | 583.68 ms | 41.82 ms |
| Peak process RSS on first join, median | 202.33 MiB | 58.51 MiB |
| Process read bytes on first join, median | 75.26 MiB | 3.24 MiB |
| Live join after the writes, one observation | 583.35 ms | 44.13 ms |

All 108 timed queries and both live queries returned the same 513 ordered
rows and value types. The previous binary also recovered the same rows
from a copy of the candidate database and WAL. The replay trace showed
513 physical candidates, including three resident candidates, and an
estimated 2.73 MiB of retained document input.
[Raw observations](../../../bench/results/paged-hash-dense-candidates-2026-12-01/comparison.json)

The harness alternated the binaries across six pairs of fresh server
processes with eight warm queries per process. The first-query timer
started after RedDB was ready. Windows could retain its cache across
launches, and the read counts came from process counters.
No Cargo or rustc process was present at the checks before and after timing.

## Admission and fallback

The paged join can collect up to 1,024 candidates. It reserves vector
space and one row of decode and projection scratch before reading bodies,
then charges retained records by their estimated heap size. The reservation
stays live through join execution. The 48 MiB workspace cap and shared
memory admission can send larger inputs through the existing scan path.
The boundary check used the paged path at 1,024 candidates and returned the
correct count through the scan at 1,025, including after WAL replay.

Cargo check and the release build ran sequentially with two jobs. All seven
Python harness tests and the focused Rust reopen regression passed.
