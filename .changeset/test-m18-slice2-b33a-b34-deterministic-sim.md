---
"@reddb-io/cli": patch
---

M-18 Slice 2 deterministic failure-simulation histories (`B-33a` sparse checkpoint & `B-34` lookup across checkpoint) plus concurrent-UPDATE fast-lookup linearizability fix:
- `B-33a` (`checkpoint_wal.rs`): channel-controlled reversed `B -> A` delivery into `WalRowReferences::remember` (same-generation, across a generation cut with old high offset vs new low offset, and cross-lane isolation proving offsets from different lanes are never compared as a global clock), end-to-end held old MVCC snapshot across update/reclaim/sparse-checkpoint/prune/reopen, authoritative `ReplaySchedule` check, and negative-control test doubles (`ReversedOrdering` + `GlobalCrossLaneClock`) that trip the oracle.
- `B-34` (`impl_fast_path.rs`): per-instance lock-free `#[cfg(test)]` cut-points (`CandidateReady`, `ResidentMiss`, `BeforeBackingRetry`) via `ChannelSimController`, exercising real checkpoint transitions from growing/sealed to paged backing, separate `ResidentMiss` (concurrent `UPDATE` + checkpoint) and `BeforeBackingRetry` (concurrent `DELETE` + checkpoint) interleavings, absent keys, cold reopen, full row+version+`rid` oracle parity, and negative controls (stale pre-loop `has_backing` skip + swapped row).
- Fix concurrent-UPDATE phantom-miss linearizability bug in `execute_fast_point_lookup_plan`: require `candidates.is_empty()` before treating an empty `attempt == 0` unique-index probe as a clean read so a candidate superseded by a completed concurrent `UPDATE` retries `attempt == 1` cleanly.
