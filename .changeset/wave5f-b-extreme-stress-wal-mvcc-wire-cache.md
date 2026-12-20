---
"@reddb-io/cli": patch
---

Wave 5F-B extreme-stress engine core: pipelined `XLogFlush` handoff+absorb group commit, 128-byte aligned cross-core atomics with lock-free idle MVCC snapshot reuse, adaptive `8→64 KiB` / `16 KiB` `FRAME_KEEP` direct wire framing, `!needs_drop` `BumpArena` (`keeper_base`), PostgreSQL-style `BufferAccessStrategy` (`256 KiB` bulk-read / `16 MiB` bulk-write) page-cache rings, and `mimalloc` (`no_thp`) global allocator for the `red` binary.
