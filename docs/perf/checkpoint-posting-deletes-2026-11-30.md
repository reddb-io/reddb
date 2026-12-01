# Batched posting deletions during checkpoint

The cold checkpoint already inserts sorted postings in batches. Its control path removes each old
posting through an independent B-tree delete. The experiment sorts the keys as before and removes
consecutive keys in one leaf before writing it. A delete that crosses the minimum occupancy ends
its batch and invokes the existing borrow or merge path. Values that need general deletion use the
ordinary path. The checkpoint retains its page ownership epoch and catalog publication sequence.

pgrust applies a similar page-local idea during B-tree VACUUM. It gathers sorted item offsets and
removes them together while holding the cleanup lock, then writes a WAL record describing the
change. RedDB batches verified keys within its own checkpoint and page-undo rules.
[pgrust page-local VACUUM deletion](https://github.com/malisper/pgrust/blob/df8a9bb44e98dc01f54e383affe3980aaaef0d49/crates/backend/access/nbtree/nbtree/src/pagedel.rs#L58)

## Checkpoint phases

Measurements used the same release executable for both arms, with
`REDDB_EXPERIMENTAL_CHECKPOINT_BATCH_POSTING_DELETES=1` in the candidate. Each process used a fresh
copy of the same stopped 100,000-row fixture and acknowledged 8,192 updates in 128 batches of 64
with synchronous durability. The harness alternated the arm order for the three repeated pairs
of payload and indexed-key updates and ran one pair with zero secondary B-trees. The result is a
diagnostic on a shared Windows and NTFS host.

Insert and removal timers cover each operation in the trees. Sorting and preparing the keys are
included in the enclosing postings phase. The table gives the median timings of logged cold deltas
and writer holds. Traces report phases above the existing 200 ms threshold. The per-posting rate
divides the total measured removal time by the number of postings in those phases.

| Case | Insert before / after (ms) | Remove before / after (ms) | Remove before / after (us per posting) | Writers held before / after (ms) |
| --- | ---: | ---: | ---: | ---: |
| No secondary index | 34.5 / 33.8 | 247.9 / 32.1 | 73.79 / 7.76 | 1,072 / 743 |
| Four secondary indexes, payload | 230.6 / 247.8 | 1,206.0 / 231.3 | 62.51 / 13.48 | 4,125 / 2,075 |
| Four secondary indexes, indexed key | 233.0 / 234.4 | 1,154.8 / 217.6 | 73.55 / 10.52 | 3,953 / 2,750 |

The no-secondary-index control still maintains the collection's key tree. Across the two
four-index cases, median removal time fell by about 81 percent. The number of cold deltas
varied across runs. Normalizing by the number of removals gives reductions of 78 percent
for payload changes and 86 percent for indexed-key changes.

## End-to-end UPDATE

The p99 and throughput columns give the medians across the three paired processes per arm, or the
single process in the no-secondary-index control.

| Case | p99 before / after (ms) | Rows/s before / after |
| --- | ---: | ---: |
| No secondary index | 1,132.8 / 800.4 | 1,092 / 1,308 |
| Four secondary indexes, payload | 4,211.9 / 3,367.5 | 509 / 452 |
| Four secondary indexes, indexed key | 4,074.3 / 2,629.0 | 494 / 608 |

All pairs completed at the ordinary 30-second write and 120-second recovery checkpoint deadlines.
The payload candidate's second run spent 12.9 and 25.7 seconds on its first two updates, before
its first traced cold delta. Their elapsed time stays in the end-to-end measurements. The
experiment stays opt-in.

## Parity and recovery

Every valid measured run checked affected-row counts, the logical row identity sample, all rows and
the applicable index probes. The harness checked results in the running server, after an abrupt
process exit, and after checkpoint and reopen.

The controlled interruption killed each release process after it applied the cold delta and
before the checkpoint reported completion of the writer hold. Both arms recovered the 2,048
previously acknowledged changes, all rows, the identity sample and the k1, k2 and k4 index probes.

[Paired samples and checkpoint trace phases](../../bench/results/checkpoint-posting-deletes-2026-11-30/before-after.json)
