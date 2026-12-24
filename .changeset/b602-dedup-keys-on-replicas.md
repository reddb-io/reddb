---
"@reddb-io/cli": patch
---

Replicas get the `DEDUP` keys of queue messages (B-602). Before, a replica that became the primary accepted a second message with the same key.
