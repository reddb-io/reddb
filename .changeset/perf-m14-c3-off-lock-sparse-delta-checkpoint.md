---
"@reddb-io/cli": patch
---

Accelerate post-publication sparse delta checkpoints and eliminate foreground write stalls by reusing buffered WAL lane readers (`CheckpointWalReader`), staging sparse cold delta validation and secondary-index projection off-lock with coalesced background handoff and headroom pacing, pre-grouping posting plans without per-entry clones, and skipping futile inline B-tree fast-paths on multi-page pure-insert flushes.
