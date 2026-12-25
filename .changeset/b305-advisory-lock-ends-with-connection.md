---
"@reddb-io/cli": patch
---

An advisory lock (`PG_ADVISORY_LOCK`, `PG_TRY_ADVISORY_LOCK`) ends when its RedWire, PostgreSQL or embedded connection closes (B-305). It used to stay until the server stopped, or passed to the next connection with the same number. A statement that waits for a lock now stops when it is cancelled, when its client leaves or when its time limit is reached.
