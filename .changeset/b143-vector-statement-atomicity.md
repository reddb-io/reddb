---
"@reddb-io/cli": patch
---

Make multi-row SQL inserts into vector collections atomic so a failed or interrupted statement cannot commit a partial batch.
