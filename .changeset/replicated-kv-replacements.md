---
"@reddb-io/cli": patch
---

Replicate keyed replacements atomically and reuse the verified base backup when multiple replicas bootstrap at the same WAL position. A fresh replica reports a failed snapshot before serving reads.
