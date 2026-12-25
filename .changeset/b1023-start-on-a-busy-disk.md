---
"@reddb-io/cli": patch
---

A server that starts while its disk is busy no longer treats a fast disk as a slow one until its next start. It now takes the fastest of up to eight small writes, not the middle one of three. A virtual disk that calls itself a spinning disk also counts as fast if its writes are.
