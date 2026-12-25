---
"@reddb-io/cli": patch
---

On a server without replicas, a `QUEUE POP` of one message no longer keeps other writers waiting until its removal is on disk (B-943).
