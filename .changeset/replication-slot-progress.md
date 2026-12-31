---
"@reddb-io/cli": patch
---

Reduce stalls during replicated writes by saving replica progress in a single durable WAL transaction on strict primaries.
