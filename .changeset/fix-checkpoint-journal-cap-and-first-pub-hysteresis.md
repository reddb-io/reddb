---
"@reddb-io/cli": patch
---

Bound checkpoint mutation journal ring-buffer capacity and eliminate 30 s first-publication lock-miss lockout (`B-35c` hysteresis):
- Compact `GrowingSegment::checkpoint_mutations` before reaching `2 * CHECKPOINT_MUTATIONS_MAX` so the deque capacity never doubles past `2 * CHECKPOINT_MUTATIONS_MAX`, and scale the `checkpoint_journal_complete_suffix_matches_uncompressed_mutation_history` memory-bound assertion to `CHECKPOINT_MUTATIONS_MAX * 96` (`<= 1.5 MiB` at `16_384`).
- Replace `first_publications` eager attempt consumption with an RAII `VolumeCheckpointTrigger` + `FirstPublicationTracker` (`asked`/`busy`/`installed` telemetry): a `vault_publication_lock.try_lock()` miss backs off with bounded exponential hysteresis (`50 -> 100 -> 200 -> 400 -> 500 ms` cap) without burning one of the 2 real checkpoint attempts or imposing a 30 s lockout.
