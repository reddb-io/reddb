---
"@reddb-io/cli": patch
---

Fix `B-35b` 3N cluster background-checkpoint storm during bursts and active repair: raise burst/repair row caps below `CHECKPOINT_MUTATIONS_MAX`, add adaptive post-checkpoint cooldown pacing, separate proactive vs critical (`>= 90%`) `AllocatorPressure` checkpoint triggers (eliminating 5 s static-`IndexMemory` 1-row checkpoint loops while preserving strict OOM safety), and log structured `source`, `threshold`, `repair_active`, and `repair_deferred` on `'background checkpoint completed'`.
