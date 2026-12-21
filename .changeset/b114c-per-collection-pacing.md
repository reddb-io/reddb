---
"@reddb-io/cli": patch
---

Start background checkpoints earlier during bulk imports and limit checkpoint pacing to writers that touch the busy collection. Add diagnostic counters for checkpoint triggers and skipped waits.
