---
"@reddb-io/cli": patch
---

Reduce post-publication sparse-delta checkpoint lock holds (`M-14` `c3`) via multi-pass linearizable off-lock catch-up, tail-append index posting bulk inserts, server-scale off-lock headroom pacing, and unconditional checkpoint phase/wait telemetry; fix elastic SQL projection post-checkpoint MVCC GC fallback cliffs and pure-CPU `Yielding` elastic slab freezes (`M-14` `c5`) with full Prometheus `/metrics` attribution.
