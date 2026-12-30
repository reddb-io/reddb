---
"@reddb-io/cli": patch
---

Speed up replica catch-up by batching fresh inserts and index updates for the same table. If recording replica progress fails during an update-only batch, restore the previous row version so the batch can be retried.
