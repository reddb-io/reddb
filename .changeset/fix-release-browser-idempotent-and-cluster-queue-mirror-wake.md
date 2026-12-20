---
"@reddb-io/cli": patch
---

Make `@reddb-io/browser` npm publish idempotent across reruns with per-attempt fresh npm cache integrity checks, and wake non-owner cluster mirror queue waiters immediately on replicated queue message inserts and `QUEUE GROUP SEEK` syncs instead of waiting for the remote poll tick.
