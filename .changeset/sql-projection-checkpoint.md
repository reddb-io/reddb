---
"@reddb-io/cli": patch
---

Speed up eligible COUNT and SUM queries over signed integer columns on standalone paged databases. Explicit checkpoints can now build selective columnar projections for ordinary SQL tables and reuse unchanged groups. Queries fall back to row execution when the projection cannot safely serve the current snapshot.
