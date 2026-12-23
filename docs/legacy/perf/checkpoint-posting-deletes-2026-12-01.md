# Posting deletions by B-tree leaf on main

This is a record of 2026-12-01. The path it measures has since become the only one, and the
switch it names is gone.

The checkpoint uses the same sorted keys, page ownership epoch, and catalog publication
sequence in both arms. The optional path removes several empty-valued postings from
the current leaf before writing it. It runs the existing rebalance as soon as a delete
crosses the minimum occupancy, and uses ordinary deletion for other stored values.
pgrust's B-tree VACUUM also collects deletions within a leaf before mutating the page.
[pgrust page-local deletion](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/access/nbtree/nbtree/src/pagedel.rs#L58)

Both arms used the same release executable at `945935bfa`, with
`REDDB_EXPERIMENTAL_CHECKPOINT_BATCH_POSTING_DELETES=1` in the candidate.
Each run copied the stopped 100,000-row database and updated 8,192 rows in
batches of 64 with synchronous WAL durability. A shared Windows host ran three
alternating pairs per four-index workload and one no-secondary-index control pair.

| Metric | Four indexes, payload | Four indexes, indexed key |
| --- | ---: | ---: |
| Median insertion phase (ms) | 228 → 228 | 209 → 216 |
| Median removal phase (ms) | 1,094 → 208 | 1,069 → 194 |
| Removal time per posting (µs) | 56.86 → 10.93 | 55.17 → 10.26 |
| Median writer hold (ms) | 3,622 → 1,797 | 4,098 → 3,557 |
| Median request p99 (ms) | 3,779 → 2,031 | 4,782 → 3,779 |
| Median rows/s | 164 → 185 | 149 → 190 |

The medians describe each arm. The median paired throughput ratios were 1.18 for
payload and 0.97 for indexed keys. The no-secondary-index control changed from
197 to 195 rows/s. In the third payload candidate, two checkpoints held writers
for 10.9 s and 8.3 s. The first spent 4.5 s in WAL sync and 5.3 s in publication.
The second spent 7.0 s in publication. Each spent about 1.1 s applying the collection
delta. Retaining those samples, throughput remains mixed across pairs. The
algorithm stays opt-in.

All 14 timed runs checked row values, the sampled logical RID and secondary
index probes while live, after an abrupt exit, and after checkpoint and reopen.
An additional cut in both arms stopped the process after 20,480 removals and
before the writer hold finished. Each recovered the 2,048 acknowledged updates.

[Paired samples](../../../bench/results/checkpoint-posting-deletes-2026-12-01/paired.json)
· [Interrupted checkpoint](../../../bench/results/checkpoint-posting-deletes-2026-12-01/interrupted.json)
