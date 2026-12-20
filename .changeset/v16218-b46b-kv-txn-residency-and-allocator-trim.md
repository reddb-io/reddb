---
"@reddb-io/cli": patch
---

Enforce bounded disk residency across explicit transactions (`BEGIN`/`COMMIT`), purge unused `mimalloc` pages under memory pressure (`mi_collect(true)`), and harden tight-budget bulk loads against container OOM (`B-46b`):

- Run statement/post-commit residency checkpoint checks at explicit `BEGIN` and `COMMIT` boundaries (sampling live `SegmentArena` bytes after write transactions, refreshing accounting, and trimming unused allocator pages off-lock).
- Register a process-global allocator trim hook (`register_allocator_trim_hook`) wired to `mimalloc`'s `mi_collect(true)` in `red` so static `musl` + `mimalloc` builds return freed arena pages immediately instead of waiting on `mimalloc`'s 1000 ms default purge delay.
- Guard off-lock volume publication handoffs under tight memory headroom (`SegmentArena >= threshold / 3`), serialize concurrent writers with bounded waiting at lock-free memory-pressure boundaries, and trim freed background staging arenas on tight/pressured budgets.
- Bypass `PlanCache` for keyed `KV`/`VAULT` commands and large mutations (`> 2 KiB`) on the parameterized AST path, and cap `SlowQueryStore` SQL retention to `2048` bytes while preserving full secret/credential redaction.
