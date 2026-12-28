---
"@reddb-io/cli": patch
---

Reduce the cost of reading document fields and filtering arrays after a checkpoint. Reuse decompression buffers across entries on the same page, move sorted results without copying each row and decode stored vector components in batches.
