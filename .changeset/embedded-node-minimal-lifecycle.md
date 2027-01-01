---
"@reddb-io/sdk": patch
"@reddb-io/cli": patch
---

Eliminate the global audit-sink thread leak, lazily start audit and deferred count-projection workers, merge embedded retention sweeping into the maintenance loop, consolidate fresh single-file database bootstrap into one metadata publication, and raise small-batch Rayon thresholds so embedded open/close stays fast and thread-clean.
