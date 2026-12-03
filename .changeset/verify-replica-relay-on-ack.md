---
"@reddb-io/cli": patch
---

Read back each new replica relay segment before acknowledging it. Replicas check retained relay segments on recovery and before promotion, and retry a failed relay write before advancing their replication cursor.
