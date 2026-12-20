---
"@reddb-io/cli": patch
---

Replace the global `admission_non_query_bytes` mutex on `try_charge_query_buffer` and the CAS retry loop on `release_query_buffer` with a lock-free 128-byte-padded `admission_committed_bytes` ledger (`M-14` Part 3), keeping query-buffer, mutation-growth, storage-reconciliation, and elastic-acceleration admission strictly linearizable under high multi-core concurrency.
