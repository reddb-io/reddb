---
"@reddb-io/cli": patch
---

A server with replicas commits transactions, `KV DELETE` and `KV INCR` without going through the changes that wait to be sent. There can be about 2,000 of them, and each such statement went through all of them twice, partly while the other writers waited.
