# Field projection for paged document joins

Both release binaries used the same 16,000-document fixture with 3,072-byte
bodies and nine text probe keys. The preparation checkpoint contained 512
matches. The same insert, two key updates and delete left 513 visible
matches before the next checkpoint. The harness used synchronous WAL
durability and disabled the background writer and result cache.

| Median after WAL replay | Full document records | Projected document records |
| --- | ---: | ---: |
| First join | 44.51 ms | 31.04 ms |
| Warm join | 37.91 ms | 24.12 ms |
| Peak process RSS on first join | 56.70 MiB | 55.62 MiB |
| Process read bytes on first join | 3.24 MiB | 3.27 MiB |

The harness alternated the binaries across six pairs of fresh processes
with eight warm queries per process. Timing began after readiness. Two warm
reference samples took 617 ms and 677 ms, each with about 72 MiB of process
reads. Both samples are included. The Windows file cache could persist
across launches. Process checks around the run confirmed an idle Rust build
workload. [Raw observations](../../../bench/results/paged-hash-join-field-projection-2026-12-01/comparison.json)

The paired runs returned the same 513 rows, in the same order and with the
same types, in all 108 timed queries and both live queries. The reference
binary also recovered the same rows from the candidate database and WAL.
The candidate trace confirmed projection for all 513 live and recovered
records. The separate debug traces after replay measured an estimated
2.73 MiB of retained input for the reference and 2.09 MiB for the candidate.
Record materialization took 11.11 ms and 1.60 ms, respectively, in those
individual observations.

## Query coverage

The loader decodes required top-level values from the native document
offset table. It keeps the join key, projected and ordered column names,
and the identity fields the executor uses to break sort ties. It collects
names across both sides because the existing join resolves name collisions
in the merged record. Whole-body reads, wildcard projections, nested paths,
filters and expressions use the full materializer.

Eight separate SQL comparisons after replay exercised name collisions,
missing columns, sort-only fields and ties, an outer join, whole-document
access, a nested path, a wildcard, a filter and a sort expression. The
focused Rust codec test and the Rust reopen regression passed against the
release libraries. Cargo check and release ran sequentially with two jobs.
