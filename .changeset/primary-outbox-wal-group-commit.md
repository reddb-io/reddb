---
"@reddb-io/cli": patch
---

Use split-phase `WalDurableGrouped` commit for primary logical replication outboxes, skip JSON-decoding already-published outbox rows in `recover_transactional_replication`, avoid redundant synchronous outbox-retirement fsyncs on steady-state primary writes, and cap the WAL-backed coalesced replica relay tail to `24` records / `24 KiB` to cut replica embedded-WAL write amplification.
