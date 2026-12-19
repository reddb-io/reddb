---
"@reddb-io/cli": patch
---

Eliminate per-chunk replica relay segment file creation/rename/dir-fsync stalls by combining multi-record replica apply + cursor + coalesced WAL-backed relay tail into a single embedded WAL `fdatasync` (sealing files every 256 records / 256 KiB / idle / validation), release `vault_publication_lock` during primary non-DDL logical WAL flushes so concurrent writers coalesce outbox flushes automatically, batch outbox retirement deletes, and switch `LogicalWalSpool` to `sync_data()`.
