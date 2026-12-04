---
"@reddb-io/cli": patch
---

Reduce embedded commit latency by skipping the group commit window for a solitary writer. Overlapping writes can still share a durable WAL publication.
