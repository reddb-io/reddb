# Paged HASH joins with writes pending checkpoint

Both binaries started from copies of the same text-key fixture used by the
previous benchmark. The join probes nine table keys against 16,000 documents
with 3,072-byte bodies. After publishing the base, each binary acknowledged
one insert, two key changes and one delete with synchronous WAL durability.
One key change moved a previous match, and the other made a nonmatching
document match. The live document count stayed at 16,000.

| Metric | Previous path | Resident rows and paged postings |
| --- | ---: | ---: |
| First join after WAL replay, median | 963.44 ms | 14.77 ms |
| Warm join after WAL replay, median | 712.69 ms | 11.27 ms |
| Peak process RSS on first join, median | 201.97 MiB | 52.89 MiB |
| Process read bytes on first join, median | 75.09 MiB | 688 KiB |
| Live join after the four writes, one observation | 1,116.22 ms | 14.50 ms |

The benchmark ran six alternating fresh-process pairs, with eight warm
queries per process. All 108 timed responses returned the same 17 ordered
rows and value types. Both live joins also returned those rows before the
processes were killed. The previous binary reopened a copy of the database
and WAL produced by the candidate and returned the same result. A trace
confirmed five resident candidates during the live join and three of 17
candidates after replay. The benchmark disabled the result cache and
background writer. [Raw observations](../../../bench/results/paged-hash-dirty-join-2026-12-01/comparison.json)

The runs shared a Windows workstation with other Rust compilations. One
candidate first request took 3,053 ms. It remains in the raw samples and in
the median calculation. Read counts are process counters, and the OS cache
can persist across process launches. The live timings are single observations.

## Coverage and fallback

The join captures the exact published primary tree, its secondary postings
and up to 256 resident rows or physical removals under the publication lock.
The lock is released before the posting and payload reads. A replaced or
removed RID hides its old posting, and matching resident keys contribute
their RIDs to the same batch. The existing executor checks snapshot
visibility and full key equality. The scan remains available when the lock
is busy, the batch exceeds its bounds, or the projection cannot cover a row.
This change uses the existing write path and storage format.

The final release build and Cargo check ran sequentially with two jobs.
Seven Python harness tests passed. Release-server checks confirmed result
parity when 257 resident rows exceeded the limit and when a literal dotted
field shadowed the join alias. The SQL from the Rust LEFT JOIN regression
was also exercised through the release server, including duplicate keys,
Unicode spelling, value types and recovery.
