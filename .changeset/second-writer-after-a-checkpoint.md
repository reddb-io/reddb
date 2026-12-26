---
"@reddb-io/cli": patch
---

Two transactions that change the same row can no longer both be confirmed. When a checkpoint ran between them, the second `COMMIT` could answer OK, and a confirmed `DELETE` then had no effect. The second one is now refused with a serialization conflict in every case, as without a checkpoint. A server that keeps all rows in memory was not affected.
