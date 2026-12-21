---
"@reddb-io/cli": patch
---

Slice `maintenance_fence` holds inside `reclaim_mvcc_tick_with` into bounded `<= 2 ms` / `<= 64`-deletion slices with fair lock handoff (`unlock_fair`), revalidating collection identity, checkpoint allowance, and MVCC snapshot cutoff on every slice resume while preserving full multi-slice idle cleanup throughput.
