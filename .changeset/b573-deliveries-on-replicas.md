---
"@reddb-io/cli": patch
---

Replicas know which queue messages are in work, also when they were read inside a transaction or from a `VERSIONED` queue. After a takeover they are delivered again only when their lock time is over (B-573).
